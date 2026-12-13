from datetime import datetime, timedelta, timezone

import pytest
from fastapi.testclient import TestClient

from burnwatch.config import Settings
from burnwatch.lightning import QueryResult
from tests.conftest import REQUIRED
from ui.app import Deps, create_app
from ui.view_model import build_dashboard, parse_ts

NOW = datetime(2026, 12, 12, 15, 0, tzinfo=timezone.utc)


def state(rid, team, cost, status="RUNNING"):
    return {"resource_id": rid, "resource_name": rid, "team": team, "source": "SIM",
            "status": status, "cost_per_hour_usd": cost}


def incident(iid, rid="sim-growth-dev-kafka", **kw):
    row = {"incident_id": iid, "resource_id": rid, "resource_name": rid, "resource_type": "KAFKA_CLUSTER",
           "source": "SIM", "kind": "IDLE", "cost_per_hour_usd": 3.0, "usd_at_risk_per_day": 72.0,
           "evidence": "RUNNING with 0 records", "owner": "alice", "team": "growth", "env": "DEV",
           "expected_pattern": None, "detected_at": "2026-12-12 14:00:00.000000+00",
           "verdict": "WASTE", "recommended_action": "STOP_STATEMENT", "rationale": "Idle cluster.",
           "confidence": 0.97, "agent_status": "SUCCESS", "raw_response": '{"verdict":"WASTE"}'}
    row.update(kw)
    return row


def dash(**kw):
    args = dict(state=[], resources=[], incidents=[], decisions=[], actions=[], now=NOW)
    args.update(kw)
    return build_dashboard(**args)


def test_parse_ts_handles_lightning_strings_and_datetimes():
    assert parse_ts("2026-12-12 08:01:44.499000+00") == datetime(2026, 12, 12, 8, 1, 44, 499000, tzinfo=timezone.utc)
    assert parse_ts("2026-12-12 08:01:44") == datetime(2026, 12, 12, 8, 1, 44, tzinfo=timezone.utc)
    assert parse_ts(NOW) == NOW
    assert parse_ts(None) is None and parse_ts("garbage") is None


def test_burn_sums_running_only():
    d = dash(state=[state("a", "payments", 2.0), state("b", "payments", 1.5),
                    state("c", "growth", 3.0), state("d", "growth", 9.0, status="STOPPED")])
    assert d.burn_per_hour == pytest.approx(6.5)
    assert d.burn_by_team == {"payments": pytest.approx(3.5), "growth": pytest.approx(3.0)}


def test_saved_today_accrues_from_done_actions():
    actions = [
        {"incident_id": "i1", "result": "DONE", "usd_per_hour_saved": 2.0,
         "executed_at": (NOW - timedelta(minutes=30)).strftime("%Y-%m-%d %H:%M:%S.%f+00")},
        {"incident_id": "i2", "result": "DRY_RUN", "usd_per_hour_saved": 5.0,
         "executed_at": "2026-12-12 14:00:00.000000+00"},
        {"incident_id": "i3", "result": "DONE", "usd_per_hour_saved": 4.0,  # yesterday: not today
         "executed_at": "2026-12-11 23:00:00.000000+00"},
    ]
    d = dash(actions=actions)
    assert d.saved_today_usd == pytest.approx(1.0)
    assert d.saved_per_hour == pytest.approx(6.0)


def test_decided_incident_leaves_open_list():
    incs = [incident("i1", detected_at="2026-12-12 14:00:00.000000+00"),
            incident("i2", rid="sim-search-api", detected_at="2026-12-12 14:30:00.000000+00"),
            incident("i3", rid="sim-payments-db", detected_at="2026-12-12 13:00:00.000000+00")]
    decisions = [{"incident_id": "i1", "resource_id": "sim-growth-dev-kafka", "decision": "APPROVE",
                  "reason": "", "decided_by": "op", "decided_at": "2026-12-12 14:10:00.000000+00"}]
    actions = [{"incident_id": "i1", "resource_id": "sim-growth-dev-kafka", "action": "STOP_STATEMENT",
                "result": "DONE", "detail": "stopped", "usd_per_hour_saved": 3.0,
                "executed_at": "2026-12-12 14:10:05.000000+00"}]
    d = dash(incidents=incs, decisions=decisions, actions=actions)
    assert [c.incident_id for c in d.open_incidents] == ["i2", "i3"]
    assert len(d.log) == 1 and d.log[0].result == "DONE" and d.log[0].decision == "APPROVE"
    assert d.log[0].resource_name == "sim-growth-dev-kafka"


def test_open_list_collapses_repeats_per_resource_and_kind():
    incs = [incident("r:IDLE:07", detected_at="2026-12-12 07:00:00.000000+00"),
            incident("r:IDLE:08", detected_at="2026-12-12 08:00:00.000000+00"),
            incident("r:SPIKE:08", kind="SPIKE", detected_at="2026-12-12 08:30:00.000000+00"),
            incident("q:IDLE:06", rid="q", detected_at="2026-12-12 06:00:00.000000+00"),
            incident("q:IDLE:05", rid="q", detected_at="2026-12-12 05:00:00.000000+00")]
    # q's newest incident was decided: its older undecided one is superseded, not open
    decisions = [{"incident_id": "q:IDLE:06", "resource_id": "q", "decision": "APPROVE", "reason": "",
                  "decided_by": "op", "decided_at": "2026-12-12 06:05:00.000000+00"}]
    d = dash(incidents=incs, decisions=decisions)
    assert [(c.incident_id, c.earlier) for c in d.open_incidents] == [("r:SPIKE:08", 0), ("r:IDLE:08", 1)]


def test_duplicate_decision_is_marked_ignored_not_done_twice():
    def dec(at):
        return {"incident_id": "i1", "resource_id": "r", "decision": "APPROVE", "reason": "", "decided_by": "op",
                "decided_at": at}
    actions = [{"incident_id": "i1", "action": "STOP_STATEMENT", "result": "DONE", "detail": "stopped",
                "usd_per_hour_saved": 3.0, "executed_at": "2026-12-12 10:11:55.000000+00"}]
    d = dash(decisions=[dec("2026-12-12 10:12:56.000000+00"), dec("2026-12-12 10:11:51.000000+00")], actions=actions)
    assert [e.result for e in d.log] == ["IGNORED", "DONE"]


def test_log_without_action_is_pending_and_newest_first():
    decisions = [
        {"incident_id": "i1", "resource_id": "r", "decision": "APPROVE", "reason": "", "decided_by": "op",
         "decided_at": "2026-12-12 14:10:00.000000+00"},
        {"incident_id": "i2", "resource_id": "r", "decision": "REJECT", "reason": "planned", "decided_by": "op",
         "decided_at": "2026-12-12 14:20:00.000000+00"},
    ]
    d = dash(decisions=decisions)
    assert [e.incident_id for e in d.log] == ["i2", "i1"]
    assert d.log[0].result == "SUPPRESSED" and d.log[1].result == "PENDING"


def test_unsure_incident_renders_without_rationale_json():
    inc = incident("i9", verdict="UNSURE", recommended_action="NOTIFY_OWNER", agent_status="FAILED",
                   rationale="Agent response could not be parsed; owner review needed.", confidence=0.0,
                   raw_response="Sorry, I cannot help with that.")
    card = dash(incidents=[inc]).open_incidents[0]
    assert card.verdict == "UNSURE" and card.recommended_action == "NOTIFY_OWNER"
    assert card.actionable is False
    assert card.rationale == "Agent response could not be parsed; owner review needed."
    # NULL agent fields must not crash or render as "None"
    card2 = dash(incidents=[incident("i10", verdict=None, recommended_action=None, rationale=None,
                                     confidence=None)]).open_incidents[0]
    assert card2.verdict == "UNSURE" and card2.recommended_action == "NOTIFY_OWNER"
    assert card2.rationale and "None" not in card2.rationale and card2.confidence == 0.0


def test_card_badge_and_actionable():
    real = incident("r1", rid="real-flink-coldchain-x", source="REAL", recommended_action="STOP_STATEMENT")
    card = dash(incidents=[real]).open_incidents[0]
    assert card.badge == "REAL" and card.actionable is True
    assert dash(incidents=[incident("s1", recommended_action="SCALE_DOWN")]).open_incidents[0].actionable
    assert dash(incidents=[incident("s2", source="SIM")]).open_incidents[0].badge == "SIM"


# ---------- app ----------

class FakeLightning:
    def __init__(self, tables=None, ready=True):
        self.tables = tables or {}
        self.ready = ready
        self.queries: list[str] = []

    def query(self, sql, max_rows=500):
        self.queries.append(sql)
        if not self.ready:
            return QueryResult([], ready=False)
        table = sql.split(" FROM ")[1].split()[0]
        rows = self.tables.get(table, [])
        if " WHERE incident_id = " in sql:
            iid = sql.split("WHERE incident_id = ")[1].strip().strip("'")
            rows = [r for r in rows if r["incident_id"] == iid]
        return QueryResult(list(rows), ready=True)


class FakeProducer:
    def __init__(self):
        self.sent: list[tuple[str, dict]] = []

    def send(self, key, value):
        self.sent.append((key, value))

    def flush(self):
        pass


def make_client(lightning):
    settings = Settings(_env_file=None, **REQUIRED)
    decisions, commands = FakeProducer(), FakeProducer()
    deps = Deps(settings=settings, lightning=lightning, decisions=lambda: decisions,
                commands=lambda: commands, now=lambda: NOW)
    return TestClient(create_app(deps)), decisions, commands


def test_dashboard_renders_when_tables_not_ready():
    client, _, _ = make_client(FakeLightning(ready=False))
    r = client.get("/partials/dashboard")
    assert r.status_code == 200 and "warming up" in r.text.lower()
    assert client.get("/").status_code == 200


def test_dashboard_renders_when_query_raises():
    class Boom(FakeLightning):
        def query(self, sql, max_rows=500):
            raise RuntimeError("Lightning query failed: boom")

    client, _, _ = make_client(Boom())
    r = client.get("/partials/dashboard")
    assert r.status_code == 200 and "warming up" in r.text.lower()


def test_dashboard_shows_incident_card():
    lt = FakeLightning({"costguard_incidents": [incident("sim-growth-dev-kafka:IDLE:2026121214")],
                        "costguard_resource_state": [state("a", "growth", 3.0)]})
    client, _, _ = make_client(lt)
    r = client.get("/partials/dashboard")
    assert r.status_code == 200
    assert "sim-growth-dev-kafka:IDLE:2026121214" in r.text and "Approve" in r.text
    assert "$3.00" in r.text  # live burn
    assert "warming up" not in r.text.lower()


def test_decision_post_publishes_record():
    lt = FakeLightning({"costguard_incidents": [incident("sim-growth-dev-kafka:IDLE:2026121214")]})
    client, decisions, _ = make_client(lt)
    r = client.post("/incidents/sim-growth-dev-kafka:IDLE:2026121214/decision", data={"decision": "APPROVE"})
    assert r.status_code == 200
    assert len(decisions.sent) == 1
    key, rec = decisions.sent[0]
    assert key == rec["incident_id"] == "sim-growth-dev-kafka:IDLE:2026121214"
    assert rec["resource_id"] == "sim-growth-dev-kafka" and rec["decision"] == "APPROVE"
    assert rec["decided_by"] == "demo-operator" and rec["decided_at"] == NOW
    # the decided incident leaves the open list at once, before Lightning catches up
    assert 'id="card-sim-growth-dev-kafka:IDLE:2026121214"' not in r.text


def test_decision_double_click_publishes_once():
    lt = FakeLightning({"costguard_incidents": [incident("i1")]})
    client, decisions, _ = make_client(lt)
    client.post("/incidents/i1/decision", data={"decision": "APPROVE"})
    client.post("/incidents/i1/decision", data={"decision": "APPROVE"})
    assert len(decisions.sent) == 1


def test_reject_without_reason_shows_error_and_publishes_nothing():
    client, decisions, _ = make_client(FakeLightning({"costguard_incidents": [incident("i1")]}))
    r = client.post("/incidents/i1/decision", data={"decision": "REJECT", "reason": "  "})
    assert r.status_code == 200 and "reason" in r.text.lower()
    assert decisions.sent == []


def test_decision_for_unknown_incident_publishes_nothing():
    client, decisions, _ = make_client(FakeLightning({"costguard_incidents": []}))
    r = client.post("/incidents/nope/decision", data={"decision": "APPROVE"})
    assert r.status_code == 200 and "not found" in r.text.lower()
    assert decisions.sent == []


def test_demo_trigger_produces_command():
    client, _, commands = make_client(FakeLightning())
    r = client.post("/demo/runaway-autoscale")
    assert r.status_code == 200
    key, cmd = commands.sent[0]
    assert key == cmd["command_id"] and cmd["scenario"] == "runaway-autoscale" and cmd["command"] == "TRIGGER"
    assert client.post("/demo/not-a-scenario").status_code == 404


def test_api_burn_returns_team_series():
    lt = FakeLightning({"costguard_resource_state": [state("a", "growth", 3.0), state("b", "payments", 1.0)]})
    client, _, _ = make_client(lt)
    client.get("/partials/dashboard")
    data = client.get("/api/burn").json()
    assert len(data["labels"]) == 1
    series = {d["label"]: d["data"] for d in data["datasets"]}
    assert series == {"growth": [3.0], "payments": [1.0]}


# ---- review fix 2: the mode badge reflects the executor, not the UI's own .env ----

def make_client_with_mode(mode):
    settings = Settings(_env_file=None, **REQUIRED)  # execute_real_actions False here
    deps = Deps(settings=settings, lightning=FakeLightning(), decisions=lambda: FakeProducer(),
                commands=lambda: FakeProducer(), now=lambda: NOW, executor_mode=lambda: mode)
    return TestClient(create_app(deps))


def test_mode_badge_shows_executor_real_even_when_ui_env_is_dry():
    r = make_client_with_mode("REAL").get("/partials/dashboard")
    assert "REAL ACTIONS ENABLED" in r.text and 'id="mode"' in r.text


def test_mode_badge_dry_and_offline():
    assert "real actions: dry run" in make_client_with_mode("DRY_RUN").get("/partials/dashboard").text
    assert "executor not running" in make_client_with_mode("OFFLINE").get("/partials/dashboard").text
