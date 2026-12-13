import json
from datetime import datetime, timezone

import httpx
import pytest

from burnwatch.collector_logic import (
    should_track,
    statement_to_resource,
    statement_to_usage,
    stopped_usage,
)
from burnwatch.config import Settings
from burnwatch.confluent_api import MetricsApi
from tests.conftest import REQUIRED

NOW = datetime(2026, 12, 12, 12, 0, tzinfo=timezone.utc)


def stmt(name, phase="RUNNING", principal="sa-123", pool="lfcp-a", created="2026-12-03T07:44:37.508488Z"):
    spec = {"compute_pool_id": pool, "stopped": phase == "STOPPED"}
    if principal is not None:
        spec["principal"] = principal
    return {"name": name, "metadata": {"created_at": created}, "spec": spec, "status": {"phase": phase}}


# --- should_track ---------------------------------------------------------

def test_should_track_excludes_costguard_and_stopped():
    assert should_track(stmt("coldchain-guardian-actions-1"))
    assert should_track(stmt("some-other-job"))
    assert not should_track(stmt("costguard-05-incidents-1"))
    assert not should_track(stmt("workspace-2026-12-03-072249-abc"))
    for phase in ("STOPPED", "COMPLETED", "FAILED", "PENDING", "DEGRADED"):
        assert not should_track(stmt("coldchain-x", phase=phase))


def test_should_track_tolerates_missing_status():
    assert not should_track({"name": "x"})
    assert not should_track({"status": {"phase": "RUNNING"}})


# --- statement_to_usage ---------------------------------------------------

def test_statement_to_usage_uses_one_cfu_and_config_price():
    u = statement_to_usage(stmt("coldchain-guardian-actions-1"), (120, 7), NOW, 0.21)
    assert u == {
        "resource_id": "real-flink-coldchain-guardian-actions-1",
        "event_ts": NOW,
        "source": "REAL",
        "resource_name": "coldchain-guardian-actions-1",
        "resource_type": "FLINK_STATEMENT",
        "team": "platform",
        "units": 1.0,
        "unit": "CFU",
        "unit_price_usd_per_hour": 0.21,
        "records_in": 120,
        "records_out": 7,
        "status": "RUNNING",
        "running_since": datetime(2026, 12, 3, 7, 44, 37, 508488, tzinfo=timezone.utc),
    }


def test_statement_to_usage_missing_created_at_is_none():
    s = stmt("a")
    del s["metadata"]["created_at"]
    assert statement_to_usage(s, (0, 0), NOW, 0.21)["running_since"] is None


def test_stopped_usage_zeroes_units_and_records():
    u = stopped_usage("coldchain-x", NOW, 0.21)
    assert u["resource_id"] == "real-flink-coldchain-x"
    assert u["status"] == "STOPPED" and u["units"] == 0.0
    assert u["records_in"] == 0 and u["records_out"] == 0
    assert u["running_since"] is None and u["source"] == "REAL"


# --- statement_to_resource ------------------------------------------------

def test_allowlist_prefix_marks_coldchain_only():
    r = statement_to_resource(stmt("coldchain-shipment-health-8"), ["coldchain-"], NOW)
    assert r == {
        "resource_id": "real-flink-coldchain-shipment-health-8",
        "resource_name": "coldchain-shipment-health-8",
        "resource_type": "FLINK_STATEMENT",
        "source": "REAL",
        "owner": "sa-123",
        "team": "platform",
        "env": "DEMO",
        "expected_pattern": None,
        "action_allowlisted": True,
        "updated_at": NOW,
    }
    assert statement_to_resource(stmt("pit-decisions-x"), ["coldchain-"], NOW)["action_allowlisted"] is False
    assert statement_to_resource(stmt("xcoldchain-y"), ["coldchain-"], NOW)["action_allowlisted"] is False
    assert statement_to_resource(stmt("demo-1"), ["coldchain-", "demo-"], NOW)["action_allowlisted"] is True
    assert statement_to_resource(stmt("coldchain-1"), [], NOW)["action_allowlisted"] is False


def test_resource_owner_falls_back_to_unknown():
    assert statement_to_resource(stmt("a", principal=None), ["coldchain-"], NOW)["owner"] == "unknown"


# --- MetricsApi -----------------------------------------------------------

def make_metrics(handler):
    s = Settings(_env_file=None, **REQUIRED)
    return MetricsApi(s, http=httpx.Client(transport=httpx.MockTransport(handler)))


def point(name, value, ts="2026-12-12T11:56:00Z"):
    return {"timestamp": ts, "value": value, "resource.flink_statement.name": name}


def test_records_by_statement_sums_and_defaults_zero():
    seen = []

    def handler(req):
        body = json.loads(req.content)
        seen.append((req, body))
        if body["aggregations"][0]["metric"] == "io.confluent.flink/num_records_in":
            data = [point("a", 10.0), point("a", 5.0, "2026-12-12T11:57:00Z"), point("b", 0.0), point("zzz", 99.0)]
        else:
            data = [point("a", 3.0), point("b", 1.0)]
        return httpx.Response(200, json={"data": data, "meta": {"pagination": {}}})

    out = make_metrics(handler).records_by_statement(["a", "b", "c"], minutes=5, pool_ids=["lfcp-a", "lfcp-b"],
                                                     now=NOW)
    assert out == {"a": (15, 3), "b": (0, 1), "c": (0, 0)}
    assert len(seen) == 2
    req, body = seen[0]
    assert req.method == "POST"
    assert str(req.url) == "https://api.telemetry.confluent.cloud/v2/metrics/cloud/query"
    assert req.headers["authorization"].startswith("Basic ")
    assert body["group_by"] == ["resource.flink_statement.name"]
    assert body["granularity"] == "PT1M"
    assert body["intervals"] == ["2026-12-12T11:55:00Z/2026-12-12T12:00:00Z"]
    assert body["filter"] == {"op": "OR", "filters": [
        {"field": "resource.compute_pool.id", "op": "EQ", "value": "lfcp-a"},
        {"field": "resource.compute_pool.id", "op": "EQ", "value": "lfcp-b"},
    ]}
    assert {b["aggregations"][0]["metric"] for _, b in seen} == {
        "io.confluent.flink/num_records_in", "io.confluent.flink/num_records_out"}


def test_records_by_statement_defaults_to_configured_pool():
    bodies = []

    def handler(req):
        bodies.append(json.loads(req.content))
        return httpx.Response(200, json={"data": []})

    assert make_metrics(handler).records_by_statement(["a"], now=NOW) == {"a": (0, 0)}
    assert bodies[0]["filter"]["filters"] == [{"field": "resource.compute_pool.id", "op": "EQ", "value": "lfcp-test"}]


def test_records_by_statement_no_names_makes_no_call():
    def handler(req):
        raise AssertionError("no request expected")

    assert make_metrics(handler).records_by_statement([], now=NOW) == {}


def test_records_by_statement_follows_page_token():
    def handler(req):
        if req.url.params.get("page_token") == "p2":
            return httpx.Response(200, json={"data": [point("a", 2.0)], "meta": {"pagination": {}}})
        return httpx.Response(200, json={"data": [point("a", 1.0)],
                                         "meta": {"pagination": {"next_page_token": "p2"}}})

    assert make_metrics(handler).records_by_statement(["a"], now=NOW) == {"a": (3, 3)}


def test_records_by_statement_error_raises():
    def handler(req):
        return httpx.Response(403, json={"errors": [{"detail": "forbidden"}]})

    with pytest.raises(RuntimeError, match="403"):
        make_metrics(handler).records_by_statement(["a"], now=NOW)


# --- collector.py: Collector.tick -----------------------------------------

from collector import Collector  # noqa: E402


class FakeFlink:
    def __init__(self, stmts):
        self.stmts = stmts

    def list_statements(self):
        return self.stmts


class FakeMetrics:
    def __init__(self, result=None, error=None):
        self.result, self.error, self.calls = result or {}, error, []

    def records_by_statement(self, names, minutes=5, pool_ids=None, now=None):
        self.calls.append((list(names), sorted(pool_ids or [])))
        if self.error:
            raise self.error
        return {n: self.result.get(n, (0, 0)) for n in names}


class FakeProducer:
    def __init__(self, log, topic):
        self.log, self.topic = log, topic

    def send(self, key, value):
        self.log.append((self.topic, key, value))

    def flush(self):
        self.log.append((self.topic, "<flush>", None))


def make_collector(stmts, metrics=None):
    log = []
    c = Collector(FakeFlink(stmts), metrics or FakeMetrics(), FakeProducer(log, "res"), FakeProducer(log, "use"),
                  cfu_price=0.21, allowlist_prefixes=["coldchain-"])
    return c, log


def sends(log):
    return [(t, k) for t, k, _ in log if k != "<flush>"]


def test_collector_produces_resources_then_usage_for_tracked_only():
    stmts = [stmt("coldchain-a", pool="lfcp-a"), stmt("other-b", pool="lfcp-b"),
             stmt("costguard-02-x"), stmt("coldchain-done", phase="COMPLETED")]
    metrics = FakeMetrics({"coldchain-a": (5, 2)})
    c, log = make_collector(stmts, metrics)
    c.tick(NOW)
    assert sends(log) == [("res", "real-flink-coldchain-a"), ("res", "real-flink-other-b"),
                          ("use", "real-flink-coldchain-a"), ("use", "real-flink-other-b")]
    assert metrics.calls == [(["coldchain-a", "other-b"], ["lfcp-a", "lfcp-b"])]
    usage = {k: v for t, k, v in log if t == "use" and v}
    assert usage["real-flink-coldchain-a"]["records_in"] == 5
    assert usage["real-flink-other-b"]["records_in"] == 0


def test_collector_emits_stopped_once_when_statement_leaves_running():
    s = stmt("coldchain-a")
    c, log = make_collector([s])
    c.tick(NOW)
    s["status"]["phase"] = "STOPPED"
    log.clear()
    c.tick(NOW)
    stopped = [v for t, k, v in log if t == "use" and v]
    assert len(stopped) == 1 and stopped[0]["status"] == "STOPPED" and stopped[0]["units"] == 0.0
    log.clear()
    c.tick(NOW)
    assert sends(log) == []


def test_collector_emits_stopped_when_statement_disappears():
    c, log = make_collector([stmt("coldchain-a")])
    c.tick(NOW)
    c.flink.stmts = []
    log.clear()
    c.tick(NOW)
    assert [(t, k, v["status"]) for t, k, v in log if v] == [("use", "real-flink-coldchain-a", "STOPPED")]


def test_collector_skips_usage_when_metrics_fail():
    # unknown record counts must not be reported as 0 (that would fake an IDLE anomaly)
    c, log = make_collector([stmt("coldchain-a")], FakeMetrics(error=RuntimeError("503")))
    c.tick(NOW)
    assert sends(log) == [("res", "real-flink-coldchain-a")]
