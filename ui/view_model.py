"""Pure view model: Lightning Table rows -> what the dashboard shows.

Lightning queries are single-table and reject aggregates, so every total is computed here.
Dollar figures only ever come from Flink's deterministic columns (never from agent text).
"""
import re
from dataclasses import dataclass, field
from datetime import datetime, timezone

ACTIONABLE = frozenset({"STOP_STATEMENT", "SCALE_DOWN"})
VERDICTS = frozenset({"WASTE", "EXPECTED", "UNSURE"})
ACTIONS = frozenset({"STOP_STATEMENT", "SCALE_DOWN", "NOTIFY_OWNER", "NONE"})
NO_RATIONALE = "No agent rationale available; owner review needed."

_TS = re.compile(r"^(\d{4}-\d{2}-\d{2})[ T](\d{2}:\d{2}:\d{2})(\.\d+)?\s*(Z|[+-]\d{2}(?::?\d{2})?)?$")


def parse_ts(value) -> datetime | None:
    """Lightning timestamp string ('2026-12-12 08:01:44.499000+00') or datetime -> aware UTC."""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)
    m = _TS.match(str(value).strip())
    if not m:
        return None
    date, time, frac, tz = m.groups()
    frac = (frac or "")[:7].ljust(7, "0") if frac else ""  # '.' + up to 6 digits
    if tz in (None, "Z"):
        tz = "+00:00"
    elif len(tz) == 3:
        tz += ":00"
    elif ":" not in tz:
        tz = tz[:3] + ":" + tz[3:]
    try:
        return datetime.fromisoformat(f"{date}T{time}{frac}{tz}").astimezone(timezone.utc)
    except ValueError:
        return None


def _f(value) -> float:
    try:
        return float(value) if value is not None else 0.0
    except (TypeError, ValueError):
        return 0.0


def _s(value, default: str = "") -> str:
    return default if value is None else str(value)


_EPOCH = datetime.min.replace(tzinfo=timezone.utc)


@dataclass
class IncidentCard:
    incident_id: str
    resource_id: str
    resource_name: str
    source: str
    kind: str
    evidence: str
    usd_at_risk_per_day: float
    cost_per_hour_usd: float
    owner: str
    team: str
    env: str
    verdict: str
    recommended_action: str
    rationale: str
    confidence: float
    actionable: bool
    badge: str
    resource_type: str = ""
    expected_pattern: str = ""
    detected_at: datetime | None = None
    earlier: int = 0  # older undecided incidents for the same resource + kind, folded into this card


@dataclass
class LogEntry:
    incident_id: str
    resource_id: str
    resource_name: str
    decision: str
    reason: str
    decided_by: str
    decided_at: datetime | None
    action: str = ""
    result: str = ""  # DONE|DRY_RUN|BLOCKED|FAILED from the executor, else PENDING/SUPPRESSED/IGNORED
    detail: str = ""
    usd_per_hour_saved: float = 0.0


@dataclass
class Dashboard:
    burn_per_hour: float = 0.0
    burn_by_team: dict[str, float] = field(default_factory=dict)
    saved_today_usd: float = 0.0
    saved_per_hour: float = 0.0
    open_incidents: list[IncidentCard] = field(default_factory=list)
    log: list[LogEntry] = field(default_factory=list)
    ready: bool = True
    running_resources: int = 0


def to_card(row: dict) -> IncidentCard:
    verdict = _s(row.get("verdict")).upper()
    verdict = verdict if verdict in VERDICTS else "UNSURE"
    action = _s(row.get("recommended_action")).upper()
    action = action if action in ACTIONS else "NOTIFY_OWNER"
    source = _s(row.get("source"), "SIM").upper()
    return IncidentCard(
        incident_id=_s(row.get("incident_id")),
        resource_id=_s(row.get("resource_id")),
        resource_name=_s(row.get("resource_name")) or _s(row.get("resource_id")),
        source=source,
        kind=_s(row.get("kind")),
        evidence=_s(row.get("evidence")),
        usd_at_risk_per_day=_f(row.get("usd_at_risk_per_day")),
        cost_per_hour_usd=_f(row.get("cost_per_hour_usd")),
        owner=_s(row.get("owner"), "unknown"),
        team=_s(row.get("team"), "unknown"),
        env=_s(row.get("env")),
        verdict=verdict,
        recommended_action=action,
        rationale=_s(row.get("rationale")).strip() or NO_RATIONALE,
        confidence=max(0.0, min(1.0, _f(row.get("confidence")))),
        actionable=action in ACTIONABLE,
        badge="REAL" if source == "REAL" else "SIM",
        resource_type=_s(row.get("resource_type")),
        expected_pattern=_s(row.get("expected_pattern")),
        detected_at=parse_ts(row.get("detected_at")),
    )


def _open_cards(incidents: list[dict], decided: set[str]) -> list[IncidentCard]:
    """Newest undecided incident per (resource, kind); older repeats fold into it as `earlier`.

    Anomaly ids are hourly, so a still-idle resource raises a new incident every hour. An undecided
    incident older than a decided one for the same resource + kind is superseded and not shown.
    """
    cards = sorted((to_card(i) for i in incidents), key=lambda c: c.detected_at or _EPOCH, reverse=True)
    newest: dict[tuple[str, str], IncidentCard] = {}
    closed: set[tuple[str, str]] = set()
    out = []
    for c in cards:  # newest first
        key = (c.resource_id, c.kind)
        if c.incident_id in decided:
            closed.add(key)
        elif key in closed:
            continue
        elif key in newest:
            newest[key].earlier += 1
        else:
            newest[key] = c
            out.append(c)
    return out


def build_dashboard(state: list[dict], resources: list[dict], incidents: list[dict], decisions: list[dict],
                    actions: list[dict], now: datetime, ready: bool = True) -> Dashboard:
    now = parse_ts(now)
    running = [r for r in state if _s(r.get("status")).upper() == "RUNNING"]
    burn_by_team: dict[str, float] = {}
    for r in running:
        team = _s(r.get("team"), "unknown")
        burn_by_team[team] = burn_by_team.get(team, 0.0) + _f(r.get("cost_per_hour_usd"))

    midnight = now.replace(hour=0, minute=0, second=0, microsecond=0)
    saved_today = saved_rate = 0.0
    for a in actions:
        if _s(a.get("result")) != "DONE":
            continue
        rate = _f(a.get("usd_per_hour_saved"))
        saved_rate += rate
        at = parse_ts(a.get("executed_at"))
        if at is not None and midnight <= at <= now:
            saved_today += rate * (now - at).total_seconds() / 3600.0

    decided = {_s(d.get("incident_id")) for d in decisions}
    names = {_s(i.get("incident_id")): _s(i.get("resource_name")) for i in incidents}
    names_by_resource = {_s(r.get("resource_id")): _s(r.get("resource_name")) for r in resources}
    cards = _open_cards(incidents, decided)

    action_by_incident = {_s(a.get("incident_id")): a for a in actions}
    log = []
    approved: set[str] = set()  # the executor acts on the first APPROVE per incident only
    for d in sorted(decisions, key=lambda d: parse_ts(d.get("decided_at")) or _EPOCH):
        iid, rid = _s(d.get("incident_id")), _s(d.get("resource_id"))
        decision = _s(d.get("decision"))
        entry = LogEntry(
            incident_id=iid, resource_id=rid,
            resource_name=names.get(iid) or names_by_resource.get(rid) or rid,
            decision=decision, reason=_s(d.get("reason")), decided_by=_s(d.get("decided_by")),
            decided_at=parse_ts(d.get("decided_at")),
        )
        a = action_by_incident.get(iid)
        if decision == "APPROVE" and iid in approved:
            entry.result, entry.detail = "IGNORED", "duplicate approval; the executor acts once per incident"
        elif decision == "APPROVE" and a is not None:
            entry.action, entry.result = _s(a.get("action")), _s(a.get("result"))
            entry.detail, entry.usd_per_hour_saved = _s(a.get("detail")), _f(a.get("usd_per_hour_saved"))
        elif decision == "APPROVE":
            entry.result = "PENDING"
        else:
            entry.result, entry.detail = "SUPPRESSED", "resource suppressed for 24h"
        if decision == "APPROVE":
            approved.add(iid)
        log.append(entry)
    log.sort(key=lambda e: e.decided_at or _EPOCH, reverse=True)

    return Dashboard(
        burn_per_hour=sum(burn_by_team.values()), burn_by_team=burn_by_team,
        saved_today_usd=saved_today, saved_per_hour=saved_rate,
        open_incidents=cards, log=log, ready=ready, running_resources=len(running),
    )
