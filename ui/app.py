"""CostGuard decision UI (local demo, unauthenticated).

    .venv\\Scripts\\uvicorn ui.app:app --port 8080

Reads only Lightning Tables (keys stay server-side), writes human decisions to costguard_decisions
and demo scenario commands to costguard_sim_commands. htmx re-renders the dashboard every 3s.
"""
import threading
import time
from collections import deque
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path

from fastapi import FastAPI, Form, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates

from costguard.decisions import make_decision, publish_decision
from costguard.executor_logic import sql_quote
from costguard.sim.catalog import SCENARIOS
from ui.view_model import Dashboard, build_dashboard

HERE = Path(__file__).parent
TABLES = {
    "state": "costguard_resource_state",
    "resources": "costguard_resources",
    "incidents": "costguard_incidents",
    "decisions": "costguard_decisions",
    "actions": "costguard_actions",
}
BURN_WINDOW = timedelta(minutes=30)
BURN_SAMPLE_EVERY_S = 2.5  # several open tabs must not oversample the chart
LOCAL_DECISION_TTL = timedelta(minutes=2)


@dataclass
class Deps:
    settings: object
    lightning: object
    decisions: Callable[[], object]  # lazy producer factories (connecting to Kafka is slow)
    commands: Callable[[], object]
    now: Callable[[], datetime] = lambda: datetime.now(timezone.utc)
    # the executor's real-actions mode from its heartbeat file: REAL | DRY_RUN | OFFLINE
    executor_mode: Callable[[], str] = lambda: "OFFLINE"


@dataclass
class UiState:
    burn: deque = field(default_factory=deque)  # (datetime, {team: $/h})
    last_sample: float = 0.0
    # decisions published by this process, shown until Lightning has them (it lags a few seconds)
    local_decisions: dict[str, dict] = field(default_factory=dict)
    lock: threading.Lock = field(default_factory=threading.Lock)


def _real_deps() -> Deps:
    from costguard.config import get_settings
    from costguard.executor_status import STATUS_PATH, read_mode
    from costguard.kafka_io import AvroProducer
    from costguard.lightning import LightningClient

    s = get_settings()
    producers: dict[str, AvroProducer] = {}
    plock = threading.Lock()

    def producer(topic: str) -> Callable[[], AvroProducer]:
        def get() -> AvroProducer:
            with plock:
                if topic not in producers:
                    producers[topic] = AvroProducer(s, topic)
                return producers[topic]
        return get

    return Deps(settings=s, lightning=LightningClient(s),
                decisions=producer("costguard_decisions"), commands=producer("costguard_sim_commands"),
                executor_mode=lambda: read_mode(STATUS_PATH, datetime.now(timezone.utc)))


def _make_command(scenario: str, now: datetime) -> dict:
    from simulator import make_command  # repo-root module; keeps one definition of the record

    return make_command(scenario, now)


def create_app(deps: Deps | None = None) -> FastAPI:
    app = FastAPI(title="CostGuard")
    app.mount("/static", StaticFiles(directory=HERE / "static"), name="static")
    templates = Jinja2Templates(directory=HERE / "templates")
    ui = UiState()
    pool = ThreadPoolExecutor(max_workers=len(TABLES))
    holder: dict[str, Deps] = {}
    holder_lock = threading.Lock()

    def d() -> Deps:
        with holder_lock:
            if "deps" not in holder:
                holder["deps"] = deps or _real_deps()
            return holder["deps"]

    def fetch() -> tuple[dict[str, list[dict]], bool, str]:
        dep = d()

        def one(table: str):
            return dep.lightning.query(f"SELECT * FROM {table}", max_rows=5000)

        futures = {k: pool.submit(one, t) for k, t in TABLES.items()}
        rows, ready, error = {}, True, ""
        for k, fut in futures.items():
            try:
                res = fut.result()
                rows[k], ready = res.rows, ready and res.ready
            except Exception as e:  # noqa: BLE001 — a bad poll shows a banner, never a 500
                rows[k], ready, error = [], False, str(e)[:300]
        return rows, ready, error

    def merge_local(decisions: list[dict], now: datetime) -> list[dict]:
        seen = {r.get("incident_id") for r in decisions}
        with ui.lock:
            for iid in list(ui.local_decisions):
                rec = ui.local_decisions[iid]
                if iid in seen or now - rec["decided_at"] > LOCAL_DECISION_TTL:
                    del ui.local_decisions[iid]
            return decisions + list(ui.local_decisions.values())

    def sample_burn(dash: Dashboard, now: datetime) -> None:
        if not dash.ready and not dash.burn_by_team:
            return
        with ui.lock:
            if time.monotonic() - ui.last_sample < BURN_SAMPLE_EVERY_S:
                return
            ui.last_sample = time.monotonic()
            ui.burn.append((now, dict(dash.burn_by_team)))
            while ui.burn and now - ui.burn[0][0] > BURN_WINDOW:
                ui.burn.popleft()

    def render_dashboard(request: Request, flash: str = "", flash_kind: str = "info") -> HTMLResponse:
        dep = d()
        now = dep.now()
        rows, ready, error = fetch()
        dash = build_dashboard(rows["state"], rows["resources"], rows["incidents"],
                               merge_local(rows["decisions"], now), rows["actions"], now, ready=ready)
        sample_burn(dash, now)
        return templates.TemplateResponse(request, "_dashboard.html", {
            "d": dash, "now": now, "error": error, "flash": flash, "flash_kind": flash_kind,
            "cfu_price": dep.settings.cfu_price_usd_per_hour,
            "executor_mode": dep.executor_mode(), "decided_by": dep.settings.decided_by,
        })

    @app.get("/", response_class=HTMLResponse)
    def index(request: Request):
        s = d().settings
        return templates.TemplateResponse(request, "index.html", {
            "scenarios": sorted(SCENARIOS), "cfu_price": s.cfu_price_usd_per_hour,
            "decided_by": s.decided_by,
        })

    @app.get("/partials/dashboard", response_class=HTMLResponse)
    def dashboard(request: Request):
        return render_dashboard(request)

    @app.post("/incidents/{incident_id}/decision", response_class=HTMLResponse)
    def decide(request: Request, incident_id: str, decision: str = Form(...), reason: str = Form("")):
        dep = d()
        with ui.lock:
            already = incident_id in ui.local_decisions  # double click: already published
        if already:
            return render_dashboard(request, "Decision already recorded.", "info")
        try:
            res = dep.lightning.query(
                f"SELECT * FROM costguard_incidents WHERE incident_id = {sql_quote(incident_id)}", max_rows=1)
        except Exception as e:  # noqa: BLE001
            return render_dashboard(request, f"Could not look up incident: {e}", "error")
        if not res.rows:
            return render_dashboard(request, f"Incident {incident_id} not found.", "error")
        incident = res.rows[0]
        try:
            record = make_decision(incident_id, incident["resource_id"], decision.upper(), reason,
                                   dep.settings.decided_by, dep.now())
        except ValueError as e:
            return render_dashboard(request, str(e), "error")
        with ui.lock:
            already = incident_id in ui.local_decisions
            if not already:
                ui.local_decisions[incident_id] = record
        if already:
            return render_dashboard(request, "Decision already recorded.", "info")
        try:
            publish_decision(dep.decisions(), record)
        except Exception as e:  # noqa: BLE001 — undo the optimistic hide so the human can retry
            with ui.lock:
                ui.local_decisions.pop(incident_id, None)
            return render_dashboard(request, f"Publishing the decision failed: {e}", "error")
        name = incident.get("resource_name") or incident["resource_id"]
        return render_dashboard(request, f"{record['decision']} recorded for {name}.", "ok")

    @app.post("/demo/{scenario}", response_class=HTMLResponse)
    def demo(request: Request, scenario: str):
        if scenario not in SCENARIOS:
            raise HTTPException(404, f"unknown scenario {scenario!r}")
        dep = d()
        cmd = _make_command(scenario, dep.now())
        try:
            producer = dep.commands()
            producer.send(cmd["command_id"], cmd)
            producer.flush()
        except Exception as e:  # noqa: BLE001
            return HTMLResponse(f'<span class="flash error">Trigger failed: {e}</span>')
        return HTMLResponse(f'<span class="flash ok">Triggered {scenario} at {cmd["issued_at"]:%H:%M:%S}Z'
                            f' — watch for an incident in ~1–3 min.</span>')

    @app.get("/api/burn")
    def burn():
        with ui.lock:
            samples = list(ui.burn)
        teams = sorted({t for _, by_team in samples for t in by_team})
        return JSONResponse({
            "labels": [ts.strftime("%H:%M:%S") for ts, _ in samples],
            "datasets": [{"label": t, "data": [round(by.get(t, 0.0), 4) for _, by in samples]} for t in teams],
        })

    return app


app = create_app()
