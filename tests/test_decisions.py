from datetime import datetime, timezone

import pytest

from burnwatch.decisions import make_decision, publish_decision

NOW = datetime(2026, 12, 12, 14, 0, tzinfo=timezone.utc)
FIELDS = {"incident_id", "resource_id", "decision", "reason", "decided_by", "decided_at"}


def test_approve_builds_full_record():
    rec = make_decision("i1", "r1", "APPROVE", "", "demo-operator", NOW)
    assert set(rec) == FIELDS
    assert rec["incident_id"] == "i1" and rec["resource_id"] == "r1"
    assert rec["decision"] == "APPROVE" and rec["decided_by"] == "demo-operator"
    assert rec["decided_at"] == NOW


def test_reject_requires_reason():
    with pytest.raises(ValueError):
        make_decision("i1", "r1", "REJECT", "", "op", NOW)
    with pytest.raises(ValueError):
        make_decision("i1", "r1", "REJECT", "   ", "op", NOW)
    assert make_decision("i1", "r1", "REJECT", " planned batch ", "op", NOW)["reason"] == "planned batch"


def test_invalid_decision_raises():
    with pytest.raises(ValueError):
        make_decision("i1", "r1", "DELETE", "x", "op", NOW)
    with pytest.raises(ValueError):
        make_decision("i1", "r1", "approve", "x", "op", NOW)


def test_snooze_default_reason():
    assert make_decision("i1", "r1", "SNOOZE", "", "op", NOW)["reason"] == "snoozed 24h"
    assert make_decision("i1", "r1", "SNOOZE", "on call", "op", NOW)["reason"] == "on call"


def test_missing_ids_raise():
    with pytest.raises(ValueError):
        make_decision("", "r1", "APPROVE", "", "op", NOW)
    with pytest.raises(ValueError):
        make_decision("i1", "", "APPROVE", "", "op", NOW)


class FakeProducer:
    def __init__(self):
        self.sent, self.flushed = [], 0

    def send(self, key, value):
        self.sent.append((key, value))

    def flush(self):
        self.flushed += 1


def test_publish_keys_by_incident_and_flushes():
    p = FakeProducer()
    rec = make_decision("i1", "r1", "APPROVE", "", "op", NOW)
    publish_decision(p, rec)
    assert p.sent == [("i1", rec)] and p.flushed == 1
