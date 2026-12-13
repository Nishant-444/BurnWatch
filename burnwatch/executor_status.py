"""Executor heartbeat file: lets the UI show the mode the executor is REALLY running in.

run_all.ps1 -ExecuteReal turns real actions on for the executor's process only, so the UI's own
settings cannot tell. The executor rewrites this file every HEARTBEAT_S; the UI reads it on each poll.
Both processes run on the same machine (local demo), from the repo root.
"""
import json
import os
from collections.abc import Sequence
from datetime import datetime
from pathlib import Path
from typing import Literal

STATUS_PATH = Path(__file__).resolve().parent.parent / ".burnwatch" / "executor_status.json"
HEARTBEAT_S = 10
STALE_AFTER_S = 45

Mode = Literal["REAL", "DRY_RUN", "OFFLINE"]


def write_status(path: Path, execute_real: bool, allowlist_prefixes: Sequence[str], now: datetime) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps({"execute_real": bool(execute_real), "allowlist_prefixes": list(allowlist_prefixes),
                               "pid": os.getpid(), "heartbeat_at": now.isoformat()}), encoding="utf-8")
    os.replace(tmp, path)


def read_mode(path: Path, now: datetime, stale_after_s: float = STALE_AFTER_S) -> Mode:
    """REAL / DRY_RUN from a fresh heartbeat; OFFLINE if missing, unreadable or stale."""
    try:
        data = json.loads(Path(path).read_text(encoding="utf-8"))
        age = (now - datetime.fromisoformat(data["heartbeat_at"])).total_seconds()
    except (OSError, ValueError, KeyError, TypeError):
        return "OFFLINE"
    if age > stale_after_s:
        return "OFFLINE"
    return "REAL" if data.get("execute_real") is True else "DRY_RUN"
