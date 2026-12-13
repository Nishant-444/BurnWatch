"""Turn an approved human decision into an action plan — the safety gate of CostGuard.

A real resource is touched only when ALL hold: decision APPROVE, incident source REAL, the
registry marks the resource action_allowlisted (exactly True), its name starts with one of the
executor's OWN allowlist prefixes (a stale or forged registry flag is not enough), real actions are
enabled, and the action is STOP_STATEMENT. Everything else is SIM, a no-op, a dry run or BLOCKED.
"""
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Literal

SUPPORTED_ACTIONS = ("STOP_STATEMENT", "SCALE_DOWN")
NO_OP_ACTIONS = ("NONE", "NOTIFY_OWNER")


@dataclass(frozen=True)
class ActionPlan:
    kind: Literal["STOP_REAL", "SIM", "NONE"]
    action: str
    result: Literal["DONE", "DRY_RUN", "BLOCKED", "SKIPPED", "FAILED"]
    usd_per_hour_saved: float
    detail: str


def plan_action(decision: dict, incident: dict, resource: dict | None, execute_real: bool, *,
                allowlist_prefixes: Sequence[str]) -> ActionPlan:
    action = incident.get("recommended_action") or "NONE"
    name = incident.get("resource_name") or incident.get("resource_id") or "?"
    if decision.get("decision") != "APPROVE":
        return ActionPlan("NONE", action, "SKIPPED", 0.0, f"decision {decision.get('decision')}: no action")
    if action in NO_OP_ACTIONS:
        return ActionPlan("NONE", action, "DONE", 0.0, "owner notified")
    if action not in SUPPORTED_ACTIONS:
        return ActionPlan("NONE", action, "BLOCKED", 0.0, f"unsupported action {action}")

    if incident.get("source") == "SIM":
        if action == "STOP_STATEMENT":
            saved = float(incident.get("cost_per_hour_usd") or 0.0)
            return ActionPlan("SIM", action, "DONE", saved, f"simulated stop of {name}")
        saved = max(0.0, float(incident.get("usd_at_risk_per_day") or 0.0) / 24)
        return ActionPlan("SIM", action, "DONE", saved, f"simulated scale-down of {name} to baseline")

    if incident.get("source") != "REAL":
        return ActionPlan("NONE", action, "BLOCKED", 0.0, f"unknown source {incident.get('source')!r}")
    if not resource or resource.get("action_allowlisted") is not True:
        return ActionPlan("NONE", action, "BLOCKED", 0.0, f"{name} is not on the action allowlist")
    stmt = incident.get("resource_name") or ""
    if not any(p and stmt.startswith(p) for p in allowlist_prefixes):
        return ActionPlan("NONE", action, "BLOCKED", 0.0,
                          f"{name} does not match the executor's allowlist {list(allowlist_prefixes)}")
    if action == "SCALE_DOWN":
        return ActionPlan("NONE", action, "BLOCKED", 0.0, "scale-down is not supported for real resources")
    if not execute_real:
        return ActionPlan("NONE", action, "DRY_RUN", 0.0, f"dry run: would stop {name}")
    return ActionPlan("STOP_REAL", action, "DONE", float(incident.get("cost_per_hour_usd") or 0.0),
                      f"stopped Flink statement {name}")


def action_record(decision: dict, incident: dict, plan: ActionPlan, now: datetime) -> dict:
    return {
        "incident_id": decision["incident_id"],
        "resource_id": incident.get("resource_id") or decision.get("resource_id"),
        "source": incident.get("source"),
        "action": plan.action,
        "result": plan.result,
        "detail": plan.detail,
        "usd_per_hour_saved": plan.usd_per_hour_saved,
        "executed_at": now,
    }


def sql_quote(value: str) -> str:
    """Single-quoted SQL string literal."""
    return "'" + str(value).replace("'", "''") + "'"
