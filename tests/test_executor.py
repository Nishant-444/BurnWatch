from datetime import datetime, timezone

import pytest

from costguard.executor_logic import ActionPlan, action_record, plan_action, sql_quote
from costguard.lightning import QueryResult
from executor import Executor

NOW = datetime(2026, 12, 12, 14, 0, tzinfo=timezone.utc)


def decision(d="APPROVE", iid="i1", rid="r1"):
    return {"incident_id": iid, "resource_id": rid, "decision": d, "reason": "", "decided_by": "op", "decided_at": NOW}


def incident(source="SIM", action="STOP_STATEMENT", iid="i1", rid="r1", name="res-1", cost=2.0, risk=48.0):
    return {"incident_id": iid, "resource_id": rid, "resource_name": name, "source": source,
            "recommended_action": action, "cost_per_hour_usd": cost, "usd_at_risk_per_day": risk}


def resource(allow=True, rid="r1", name="res-1"):
    return {"resource_id": rid, "resource_name": name, "action_allowlisted": allow}


# ---- plan_action: one test per rule ----

@pytest.mark.parametrize("d", ["REJECT", "SNOOZE"])
def test_non_approve_skipped(d):
    p = plan_action(decision(d), incident(), resource(), execute_real=True)
    assert (p.kind, p.result, p.usd_per_hour_saved) == ("NONE", "SKIPPED", 0.0)


@pytest.mark.parametrize("src", ["SIM", "REAL"])
@pytest.mark.parametrize("act", ["NONE", "NOTIFY_OWNER"])
def test_none_or_notify_is_done_owner_notified(src, act):
    p = plan_action(decision(), incident(source=src, action=act), resource(allow=False), execute_real=True)
    assert (p.kind, p.result, p.usd_per_hour_saved, p.detail) == ("NONE", "DONE", 0.0, "owner notified")
    assert p.action == act


def test_sim_stop_saves_cost_per_hour():
    p = plan_action(decision(), incident(cost=3.0), resource(), execute_real=False)
    assert (p.kind, p.action, p.result) == ("SIM", "STOP_STATEMENT", "DONE")
    assert p.usd_per_hour_saved == pytest.approx(3.0)


def test_sim_scale_down_saves_risk_delta_per_hour():
    p = plan_action(decision(), incident(action="SCALE_DOWN", cost=6.0, risk=96.0), resource(), execute_real=False)
    assert (p.kind, p.action, p.result) == ("SIM", "SCALE_DOWN", "DONE")
    assert p.usd_per_hour_saved == pytest.approx(4.0)


def test_sim_ignores_allowlist_and_missing_resource():
    p = plan_action(decision(), incident(), None, execute_real=False)
    assert (p.kind, p.result) == ("SIM", "DONE")


def test_not_allowlisted_blocks():
    for execute_real in (False, True):
        p = plan_action(decision(), incident(source="REAL"), resource(allow=False), execute_real=execute_real)
        assert (p.kind, p.result, p.usd_per_hour_saved) == ("NONE", "BLOCKED", 0.0)


def test_real_missing_resource_blocks():
    p = plan_action(decision(), incident(source="REAL"), None, execute_real=True)
    assert (p.kind, p.result) == ("NONE", "BLOCKED")


def test_real_disabled_is_dry_run():
    p = plan_action(decision(), incident(source="REAL", name="coldchain-x"), resource(name="coldchain-x"), execute_real=False)
    assert (p.kind, p.result, p.usd_per_hour_saved) == ("NONE", "DRY_RUN", 0.0)
    assert p.detail == "dry run: would stop coldchain-x"


def test_real_enabled_stop_is_stop_real():
    p = plan_action(decision(), incident(source="REAL", cost=0.21), resource(), execute_real=True)
    assert (p.kind, p.action, p.result) == ("STOP_REAL", "STOP_STATEMENT", "DONE")
    assert p.usd_per_hour_saved == pytest.approx(0.21)


@pytest.mark.parametrize("execute_real", [False, True])
def test_real_scale_down_blocked(execute_real):
    p = plan_action(decision(), incident(source="REAL", action="SCALE_DOWN"), resource(), execute_real=execute_real)
    assert (p.kind, p.result) == ("NONE", "BLOCKED")


def test_unknown_action_blocked():
    p = plan_action(decision(), incident(action="DELETE_CLUSTER"), resource(), execute_real=True)
    assert (p.kind, p.result) == ("NONE", "BLOCKED")


def test_allowlisted_must_be_true_not_truthy():
    p = plan_action(decision(), incident(source="REAL"), resource(allow="false"), execute_real=True)
    assert p.result == "BLOCKED"


def test_sql_quote_escapes():
    assert sql_quote("a'b") == "'a''b'"


def test_action_record_shape():
    plan = ActionPlan("SIM", "STOP_STATEMENT", "DONE", 2.0, "stopped")
    rec = action_record(decision(), incident(), plan, NOW)
    assert rec == {"incident_id": "i1", "resource_id": "r1", "source": "SIM", "action": "STOP_STATEMENT",
                   "result": "DONE", "detail": "stopped", "usd_per_hour_saved": 2.0, "executed_at": NOW}


# ---- Executor.handle with fakes ----

class FakeLightning:
    def __init__(self, incidents=(), resources=(), actions=()):
        self.tables = {"costguard_incidents": list(incidents), "costguard_resources": list(resources),
                       "costguard_actions": list(actions)}
        self.queries = []

    def query(self, sql, max_rows=500):
        self.queries.append(sql)
        table = next(t for t in self.tables if f"FROM {t}" in sql)
        rows = self.tables[table]
        if "WHERE" in sql:
            key = sql.split("WHERE ")[1].split(" =")[0].strip()
            val = sql.split("= '")[1].rsplit("'", 1)[0].replace("''", "'")
            rows = [r for r in rows if r.get(key) == val]
        return QueryResult(list(rows), ready=True)


class FakeProducer:
    def __init__(self):
        self.sent = []

    def send(self, key, value):
        self.sent.append((key, value))

    def flush(self):
        pass


class FakeFlink:
    def __init__(self, fail=False):
        self.stopped, self.fail = [], fail

    def stop_statement(self, name):
        self.stopped.append(name)
        if self.fail:
            raise RuntimeError("409 conflict")


def make_exec(inc, res, execute_real=True, actions=(), flink=None):
    ex = Executor(FakeLightning([inc], [res], actions), FakeProducer(), flink or FakeFlink(),
                  execute_real=execute_real, now=lambda: NOW, lookup_wait_s=0)
    ex.seed()
    return ex


def test_executor_idempotent_per_incident():
    ex = make_exec(incident(source="REAL", name="coldchain-x"), resource(name="coldchain-x"))
    first = ex.handle(decision())
    second = ex.handle(decision())
    assert first.kind == "STOP_REAL" and second is None
    assert len(ex.producer.sent) == 1
    assert ex.flink.stopped == ["coldchain-x"]


def test_executor_seeds_done_from_actions_table():
    ex = make_exec(incident(), resource(), actions=[{"incident_id": "i1"}])
    assert ex.handle(decision()) is None and ex.producer.sent == []


def test_executor_publishes_action_keyed_by_incident_with_incident_source():
    ex = make_exec(incident(source="SIM"), resource())
    ex.handle(decision())
    key, rec = ex.producer.sent[0]
    assert key == "i1" and rec["source"] == "SIM" and rec["result"] == "DONE" and rec["executed_at"] == NOW


def test_executor_stop_failure_writes_failed_once():
    ex = make_exec(incident(source="REAL"), resource(), flink=FakeFlink(fail=True))
    plan = ex.handle(decision())
    assert plan.result == "FAILED" and plan.usd_per_hour_saved == 0.0 and "409 conflict" in plan.detail
    assert ex.handle(decision()) is None
    assert len(ex.producer.sent) == 1 and len(ex.flink.stopped) == 1


def test_executor_dry_run_never_calls_api():
    ex = make_exec(incident(source="REAL"), resource(), execute_real=False)
    assert ex.handle(decision()).result == "DRY_RUN" and ex.flink.stopped == []


def test_executor_reject_publishes_nothing_and_allows_later_approve():
    ex = make_exec(incident(), resource())
    assert ex.handle(decision("REJECT")).result == "SKIPPED"
    assert ex.producer.sent == []
    assert ex.handle(decision()).result == "DONE"


def test_executor_unknown_incident_returns_none():
    ex = make_exec(incident(iid="other"), resource())
    assert ex.handle(decision()) is None and ex.producer.sent == []
