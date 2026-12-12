from datetime import datetime, timedelta, timezone

import pytest

from costguard.kafka_io import KEY_FIELDS, key_record, prepare_value, to_avro_ts

ALL_TOPICS = {
    "costguard_usage": "resource_id",
    "costguard_resources": "resource_id",
    "costguard_resource_state": "resource_id",
    "costguard_anomalies": "anomaly_id",
    "costguard_incidents": "incident_id",
    "costguard_decisions": "incident_id",
    "costguard_actions": "incident_id",
    "costguard_suppressions": "resource_id",
    "costguard_sim_commands": "command_id",
}


def test_key_record_wraps_key_field():
    assert key_record("costguard_usage", "r1") == {"resource_id": "r1"}
    assert key_record("costguard_decisions", "inc-1") == {"incident_id": "inc-1"}


def test_key_fields_cover_all_nine_tables():
    assert KEY_FIELDS == ALL_TOPICS


def test_key_record_unknown_topic_raises():
    with pytest.raises(KeyError):
        key_record("not_a_costguard_topic", "x")


def test_to_avro_ts_makes_naive_utc():
    out = to_avro_ts(datetime(2026, 12, 12, 10, 0, 0))
    assert out.tzinfo is not None
    assert out.utcoffset() == timedelta(0)
    assert out == datetime(2026, 12, 12, 10, 0, 0, tzinfo=timezone.utc)


def test_to_avro_ts_converts_other_zones_to_utc():
    ist = timezone(timedelta(hours=5, minutes=30))
    out = to_avro_ts(datetime(2026, 12, 12, 15, 30, tzinfo=ist))
    assert out.utcoffset() == timedelta(0)
    assert (out.hour, out.minute) == (10, 0)


def test_to_avro_ts_passes_none_through():
    assert to_avro_ts(None) is None


def test_prepare_value_normalizes_datetimes_only():
    naive = datetime(2026, 12, 12, 10, 0, 0)
    out = prepare_value({"event_ts": naive, "running_since": None, "units": 1.5, "team": "growth"})
    assert out["event_ts"] == naive.replace(tzinfo=timezone.utc)
    assert out["running_since"] is None and out["units"] == 1.5 and out["team"] == "growth"


def test_tables_sql_defines_exactly_the_keyed_topics():
    import re
    from pathlib import Path

    from costguard.sqlfiles import split_sql

    stmts = split_sql((Path(__file__).parent.parent / "flink" / "01_tables.sql").read_text(encoding="utf-8"))
    found = {}
    for s in stmts:
        name = re.match(r"CREATE TABLE IF NOT EXISTS (\w+)", s).group(1)
        key = re.search(r"(?:PRIMARY KEY|DISTRIBUTED BY HASH)\s*\((\w+)\)", s).group(1)
        assert re.search(rf"\b{key} STRING NOT NULL", s), name
        assert "'value.fields-include' = 'all'" in s, name
        found[name] = key
    assert found == KEY_FIELDS
