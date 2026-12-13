"""Real Confluent Flink statements -> costguard_usage / costguard_resources records (pure functions)."""
from datetime import datetime

EXCLUDED_PREFIXES = ("costguard-", "workspace-")
RESOURCE_TYPE = "FLINK_STATEMENT"
TEAM = "platform"


def resource_id_for(name: str) -> str:
    return "real-flink-" + name


def should_track(stmt: dict) -> bool:
    name = stmt.get("name") or ""
    phase = (stmt.get("status") or {}).get("phase")
    return bool(name) and phase == "RUNNING" and not name.startswith(EXCLUDED_PREFIXES)


def _parse_ts(value: str | None) -> datetime | None:
    if not value:
        return None
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def _usage(name: str, now: datetime, cfu_price: float, *, units: float, records: tuple[int, int],
           status: str, running_since: datetime | None) -> dict:
    return {
        "resource_id": resource_id_for(name),
        "event_ts": now,
        "source": "REAL",
        "resource_name": name,
        "resource_type": RESOURCE_TYPE,
        "team": TEAM,
        "units": units,
        "unit": "CFU",
        "unit_price_usd_per_hour": cfu_price,
        "records_in": int(records[0]),
        "records_out": int(records[1]),
        "status": status,
        "running_since": running_since,
    }


def statement_to_usage(stmt: dict, records: tuple[int, int], now: datetime, cfu_price: float) -> dict:
    """One RUNNING statement = 1 CFU (Confluent's per-statement minimum) at the configured price."""
    created = (stmt.get("metadata") or {}).get("created_at")
    return _usage(stmt["name"], now, cfu_price, units=1.0, records=records, status="RUNNING",
                  running_since=_parse_ts(created))


def stopped_usage(name: str, now: datetime, cfu_price: float) -> dict:
    """Final record for a statement that left RUNNING, so its live burn drops to $0."""
    return _usage(name, now, cfu_price, units=0.0, records=(0, 0), status="STOPPED", running_since=None)


def statement_to_resource(stmt: dict, allowlist_prefixes: list[str], now: datetime) -> dict:
    name = stmt["name"]
    return {
        "resource_id": resource_id_for(name),
        "resource_name": name,
        "resource_type": RESOURCE_TYPE,
        "source": "REAL",
        "owner": (stmt.get("spec") or {}).get("principal") or "unknown",
        "team": TEAM,
        "env": "DEMO",
        "expected_pattern": None,
        "action_allowlisted": any(p and name.startswith(p) for p in allowlist_prefixes),
        "updated_at": now,
    }
