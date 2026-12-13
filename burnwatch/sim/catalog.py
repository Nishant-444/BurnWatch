"""Simulated multi-team resources: 5 teams x 4 resources, list-price-like unit prices."""
from dataclasses import dataclass
from datetime import datetime, timedelta


@dataclass
class SimResource:
    resource_id: str
    resource_name: str
    resource_type: str  # FLINK_STATEMENT | KAFKA_CLUSTER | CONNECTOR | COMPUTE | DB
    team: str
    owner: str
    env: str  # PROD | DEV | DEMO
    unit: str  # CFU | CKU | TASK | VCPU
    base_units: float
    unit_price_usd_per_hour: float
    base_records_per_sample: int
    expected_pattern: str | None
    units: float
    records_multiplier: float = 1.0
    running: bool = True
    running_since: datetime | None = None


SCENARIOS: dict[str, str] = {
    "forgotten-dev-cluster": "sim-growth-dev-kafka",
    "runaway-autoscale": "sim-ml-platform-feature-job",
    "nightly-batch": "sim-data-eng-nightly-etl",
}

# Unit prices (USD per unit-hour), roughly list-price shaped.
_PRICE = {"CFU": 0.21, "CKU": 1.50, "TASK": 0.10, "VCPU": 0.048}

# (team, name, type, env, unit, base_units, base_records_per_sample, expected_pattern, days_running)
_SPECS: list[tuple[str, str, str, str, str, float, int, str | None, int]] = [
    ("payments", "ledger-kafka", "KAFKA_CLUSTER", "PROD", "CKU", 4, 52_000, None, 210),
    ("payments", "fraud-scoring", "FLINK_STATEMENT", "PROD", "CFU", 10, 18_000, None, 95),
    ("payments", "settlement-db", "DB", "PROD", "VCPU", 16, 6_500, None, 400),
    ("payments", "stripe-sink", "CONNECTOR", "PROD", "TASK", 4, 9_000, None, 120),
    ("search", "indexer", "FLINK_STATEMENT", "PROD", "CFU", 8, 25_000, None, 60),
    ("search", "query-api", "COMPUTE", "PROD", "VCPU", 32, 40_000, None, 180),
    ("search", "elastic-sink", "CONNECTOR", "PROD", "TASK", 6, 24_000, None, 75),
    ("search", "staging-kafka", "KAFKA_CLUSTER", "DEV", "CKU", 1, 1_200, None, 30),
    ("ml-platform", "feature-job", "COMPUTE", "PROD", "VCPU", 16, 14_000, None, 45),
    ("ml-platform", "training-gpu", "COMPUTE", "DEV", "VCPU", 48, 2_000,
     "weekly retraining; heavy compute on Sundays", 20),
    ("ml-platform", "embeddings", "FLINK_STATEMENT", "PROD", "CFU", 6, 8_000, None, 33),
    ("ml-platform", "feature-store-db", "DB", "PROD", "VCPU", 8, 11_000, None, 150),
    ("data-eng", "nightly-etl", "COMPUTE", "PROD", "VCPU", 24, 5_000,
     "nightly batch; large spikes expected during scheduled runs", 300),
    ("data-eng", "cdc-source", "CONNECTOR", "PROD", "TASK", 2, 7_500, None, 260),
    ("data-eng", "lake-compaction", "FLINK_STATEMENT", "PROD", "CFU", 4, 3_000, None, 90),
    ("data-eng", "warehouse-db", "DB", "PROD", "VCPU", 32, 4_000, None, 500),
    ("growth", "dev-kafka", "KAFKA_CLUSTER", "DEV", "CKU", 2, 900, None, 14),
    ("growth", "ab-test-agg", "FLINK_STATEMENT", "PROD", "CFU", 3, 6_000, None, 40),
    ("growth", "clickstream-source", "CONNECTOR", "PROD", "TASK", 3, 30_000, None, 110),
    ("growth", "demo-dashboard", "COMPUTE", "DEMO", "VCPU", 4, 400, None, 7),
]


def build_catalog(now: datetime) -> list[SimResource]:
    return [
        SimResource(
            resource_id=f"sim-{team}-{name}",
            resource_name=f"{team}/{name}",
            resource_type=rtype,
            team=team,
            owner=f"{team}-oncall@example.com",
            env=env,
            unit=unit,
            base_units=float(units),
            unit_price_usd_per_hour=_PRICE[unit],
            base_records_per_sample=records,
            expected_pattern=pattern,
            units=float(units),
            running_since=now - timedelta(days=days),
        )
        for team, name, rtype, env, unit, units, records, pattern, days in _SPECS
    ]
