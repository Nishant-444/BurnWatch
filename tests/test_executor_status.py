"""Review fix 2: the UI shows the executor's real-actions mode, read from a heartbeat file."""
import json
from datetime import datetime, timedelta, timezone

from burnwatch.executor_status import read_mode, write_status

NOW = datetime(2026, 12, 13, 5, 0, tzinfo=timezone.utc)


def test_roundtrip_real_and_dry(tmp_path):
    p = tmp_path / "s.json"
    write_status(p, execute_real=True, allowlist_prefixes=["coldchain-"], now=NOW)
    assert read_mode(p, NOW + timedelta(seconds=5)) == "REAL"
    write_status(p, execute_real=False, allowlist_prefixes=["coldchain-"], now=NOW)
    assert read_mode(p, NOW) == "DRY_RUN"
    assert json.loads(p.read_text())["allowlist_prefixes"] == ["coldchain-"]


def test_stale_missing_or_corrupt_is_offline(tmp_path):
    p = tmp_path / "s.json"
    assert read_mode(p, NOW) == "OFFLINE"
    write_status(p, execute_real=True, allowlist_prefixes=[], now=NOW)
    assert read_mode(p, NOW + timedelta(seconds=61)) == "OFFLINE"
    p.write_text("{not json")
    assert read_mode(p, NOW) == "OFFLINE"


def test_write_creates_parent_dir(tmp_path):
    p = tmp_path / "nested" / "s.json"
    write_status(p, execute_real=False, allowlist_prefixes=[], now=NOW)
    assert read_mode(p, NOW) == "DRY_RUN"
