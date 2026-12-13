"""Human decisions on incidents, as events on costguard_decisions.

The UI builds a record with make_decision and publishes it; the executor acts on APPROVE, and
Flink (flink/06_suppressions.sql) turns REJECT/SNOOZE into a 24h suppression of the resource.
"""
from datetime import datetime

DECISIONS = frozenset({"APPROVE", "REJECT", "SNOOZE"})
SNOOZE_DEFAULT_REASON = "snoozed 24h"
TOPIC = "costguard_decisions"


def make_decision(
    incident_id: str, resource_id: str, decision: str, reason: str, decided_by: str, now: datetime
) -> dict:
    if decision not in DECISIONS:
        raise ValueError(f"decision must be one of {sorted(DECISIONS)}, got {decision!r}")
    if not incident_id or not resource_id:
        raise ValueError("incident_id and resource_id are required")
    reason = (reason or "").strip()
    if decision == "REJECT" and not reason:
        raise ValueError("a REJECT needs a reason")
    if decision == "SNOOZE" and not reason:
        reason = SNOOZE_DEFAULT_REASON
    return {
        "incident_id": incident_id,
        "resource_id": resource_id,
        "decision": decision,
        "reason": reason,
        "decided_by": decided_by,
        "decided_at": now,
    }


def publish_decision(producer, record: dict) -> None:
    """Send one decision keyed by incident_id and wait for delivery (raises on failure)."""
    producer.send(record["incident_id"], record)
    producer.flush()
