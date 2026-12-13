import random
from datetime import datetime, timedelta, timezone

import pytest

from burnwatch.sim.catalog import SCENARIOS, SimResource, build_catalog
from burnwatch.sim.engine import SimEngine

NOW = datetime(2026, 12, 12, 14, 0, tzinfo=timezone.utc)
TEAMS = {"payments", "search", "ml-platform", "data-eng", "growth"}
USAGE_FIELDS = {
    "resource_id", "event_ts", "source", "resource_name", "resource_type", "team", "units", "unit",
    "unit_price_usd_per_hour", "records_in", "records_out", "status", "running_since",
}
RESOURCE_FIELDS = {
    "resource_id", "resource_name", "resource_type", "source", "owner", "team", "env",
    "expected_pattern", "action_allowlisted", "updated_at",
}


def by_id(records):
    return {r["resource_id"]: r for r in records}


@pytest.fixture
def eng():
    return SimEngine(build_catalog(NOW), random.Random(42))


def test_catalog_has_five_teams_twenty_resources_and_scenario_targets():
    cat = build_catalog(NOW)
    assert len(cat) == 20
    assert all(isinstance(r, SimResource) for r in cat)
    assert {r.team for r in cat} == TEAMS
    ids = {r.resource_id for r in cat}
    assert len(ids) == 20
    assert all(r.resource_id.startswith(f"sim-{r.team}-") for r in cat)
    res = {r.resource_id: r for r in cat}
    etl = res["sim-data-eng-nightly-etl"]
    assert etl.resource_type == "COMPUTE"
    assert etl.expected_pattern == "nightly batch; large spikes expected during scheduled runs"
    dev = res["sim-growth-dev-kafka"]
    assert dev.resource_type == "KAFKA_CLUSTER" and dev.env == "DEV"
    feat = res["sim-ml-platform-feature-job"]
    assert feat.resource_type == "COMPUTE" and feat.env == "PROD"
    assert set(SCENARIOS.values()) <= ids
    assert SCENARIOS == {
        "forgotten-dev-cluster": "sim-growth-dev-kafka",
        "runaway-autoscale": "sim-ml-platform-feature-job",
        "nightly-batch": "sim-data-eng-nightly-etl",
    }


def test_tick_emits_one_record_per_resource_with_cost_fields(eng):
    recs = eng.tick(NOW)
    assert len(recs) == 20
    for r in recs:
        assert set(r) == USAGE_FIELDS
        assert r["unit_price_usd_per_hour"] > 0
        assert r["units"] > 0
        assert r["status"] == "RUNNING"
        assert r["source"] == "SIM"
        assert r["event_ts"] == NOW
        assert r["running_since"] is not None and r["running_since"] <= NOW
        assert isinstance(r["records_in"], int) and isinstance(r["records_out"], int)


def test_steady_state_never_idle_and_units_flat(eng):
    """No false IDLE (records_in > 0 always) and no false SPIKE (units constant) at steady state."""
    first = by_id(eng.tick(NOW))
    for i in range(1, 24 * 4):  # every 15 min for a day: covers the diurnal trough
        recs = by_id(eng.tick(NOW + timedelta(minutes=15 * i)))
        for rid, r in recs.items():
            assert r["records_in"] > 0, rid
            assert r["units"] == first[rid]["units"]


def test_records_noise_within_ten_percent_of_diurnal_base(eng):
    res = {r.resource_id: r for r in eng.resources}
    for i in range(50):
        t = NOW + timedelta(minutes=7 * i)
        for r in eng.tick(t):
            base = res[r["resource_id"]].base_records_per_sample * eng.diurnal(t)
            assert base * 0.9 - 1 <= r["records_in"] <= base * 1.1


def test_forgotten_dev_cluster_zeroes_records(eng):
    assert eng.trigger("forgotten-dev-cluster") == "sim-growth-dev-kafka"
    rec = by_id(eng.tick(NOW))["sim-growth-dev-kafka"]
    assert rec["records_in"] == 0 and rec["units"] > 0
    assert rec["status"] == "RUNNING"


def test_runaway_autoscale_multiplies_units_not_records(eng):
    before = by_id(eng.tick(NOW))["sim-ml-platform-feature-job"]
    assert eng.trigger("runaway-autoscale") == "sim-ml-platform-feature-job"
    after = by_id(eng.tick(NOW))["sim-ml-platform-feature-job"]
    assert after["units"] == pytest.approx(before["units"] * 6)
    assert after["records_in"] == pytest.approx(before["records_in"], rel=0.25)


def test_nightly_batch_multiplies_units_and_records(eng):
    before = by_id(eng.tick(NOW))["sim-data-eng-nightly-etl"]
    eng.trigger("nightly-batch")
    after = by_id(eng.tick(NOW))["sim-data-eng-nightly-etl"]
    assert after["units"] == pytest.approx(before["units"] * 5)
    assert after["records_in"] >= before["records_in"] * 5 * 0.8


def test_trigger_does_not_compound(eng):
    eng.trigger("runaway-autoscale")
    eng.trigger("runaway-autoscale")
    res = {r.resource_id: r for r in eng.resources}["sim-ml-platform-feature-job"]
    assert res.units == pytest.approx(res.base_units * 6)


def test_apply_stop_action_stops_resource(eng):
    eng.apply_action({"resource_id": "sim-growth-dev-kafka", "source": "SIM", "action": "STOP_STATEMENT", "result": "DONE"})
    rec = by_id(eng.tick(NOW))["sim-growth-dev-kafka"]
    assert rec["status"] == "STOPPED"
    assert rec["units"] == 0
    assert rec["records_in"] == 0 and rec["records_out"] == 0
    assert rec["running_since"] is None


def test_apply_scale_down_restores_base_units(eng):
    eng.trigger("runaway-autoscale")
    eng.apply_action({"resource_id": "sim-ml-platform-feature-job", "source": "SIM", "action": "SCALE_DOWN", "result": "DONE"})
    res = {r.resource_id: r for r in eng.resources}["sim-ml-platform-feature-job"]
    rec = by_id(eng.tick(NOW))["sim-ml-platform-feature-job"]
    assert rec["units"] == pytest.approx(res.base_units)
    assert rec["status"] == "RUNNING"


@pytest.mark.parametrize(
    "action",
    [
        {"resource_id": "sim-growth-dev-kafka", "source": "REAL", "action": "STOP_STATEMENT", "result": "DONE"},
        {"resource_id": "sim-growth-dev-kafka", "source": "SIM", "action": "STOP_STATEMENT", "result": "DRY_RUN"},
        {"resource_id": "sim-growth-dev-kafka", "source": "SIM", "action": "STOP_STATEMENT", "result": "BLOCKED"},
        {"resource_id": "sim-growth-dev-kafka", "source": "SIM", "action": "STOP_STATEMENT", "result": "FAILED"},
        {"resource_id": "sim-growth-dev-kafka", "source": "SIM", "action": "NOTIFY_OWNER", "result": "DONE"},
        {"resource_id": "sim-growth-dev-kafka", "source": "SIM", "action": "NONE", "result": "DONE"},
        {"resource_id": "sim-does-not-exist", "source": "SIM", "action": "STOP_STATEMENT", "result": "DONE"},
    ],
)
def test_apply_action_ignores_real_and_non_done(eng, action):
    eng.trigger("runaway-autoscale")
    before = by_id(eng.tick(NOW))
    eng.apply_action(action)
    after = by_id(eng.tick(NOW))
    for rid in before:
        assert after[rid]["status"] == before[rid]["status"] == "RUNNING"
        assert after[rid]["units"] == before[rid]["units"]


def test_trigger_restarts_stopped_resource(eng):
    eng.apply_action({"resource_id": "sim-growth-dev-kafka", "source": "SIM", "action": "STOP_STATEMENT", "result": "DONE"})
    eng.tick(NOW)
    eng.trigger("forgotten-dev-cluster")
    later = NOW + timedelta(minutes=1)
    rec = by_id(eng.tick(later))["sim-growth-dev-kafka"]
    assert rec["status"] == "RUNNING" and rec["units"] > 0 and rec["records_in"] == 0
    assert rec["running_since"] is not None


def test_unknown_scenario_raises(eng):
    with pytest.raises(ValueError):
        eng.trigger("no-such-scenario")


def test_registry_records(eng):
    recs = eng.registry_records(NOW)
    assert len(recs) == 20
    for r in recs:
        assert set(r) == RESOURCE_FIELDS
        assert r["source"] == "SIM"
        assert r["action_allowlisted"] is True
        assert r["updated_at"] == NOW
        assert r["env"] in {"PROD", "DEV", "DEMO"}
        assert r["owner"]
    assert by_id(recs)["sim-data-eng-nightly-etl"]["expected_pattern"].startswith("nightly batch")


def test_sim_command_record_shape():
    from simulator import make_command

    cmd = make_command("nightly-batch", NOW)
    assert set(cmd) == {"command_id", "command", "scenario", "issued_at"}
    assert cmd["command"] == "TRIGGER" and cmd["scenario"] == "nightly-batch"
    assert cmd["issued_at"] == NOW and cmd["command_id"]
    with pytest.raises(ValueError):
        make_command("bogus", NOW)
