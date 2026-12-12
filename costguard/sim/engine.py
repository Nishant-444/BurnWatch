"""Deterministic-given-rng simulation of per-resource usage, scenarios and remediation."""
import math
import random
from datetime import datetime, timezone

from costguard.sim.catalog import SCENARIOS, SimResource

DIURNAL_AMPLITUDE = 0.3  # traffic swings +-30% over the day (peak 15:00 UTC, trough 03:00 UTC)
NOISE = 0.10  # +-10% per-sample noise on records
RECORDS_OUT_RATIO = 0.95


class SimEngine:
    def __init__(self, catalog: list[SimResource], rng: random.Random):
        self.resources = catalog
        self._by_id = {r.resource_id: r for r in catalog}
        self._rng = rng
        self._last_now: datetime | None = None

    @staticmethod
    def diurnal(now: datetime) -> float:
        hour = now.astimezone(timezone.utc).hour + now.minute / 60
        return 1 + DIURNAL_AMPLITUDE * math.sin(2 * math.pi * (hour - 9) / 24)

    def tick(self, now: datetime) -> list[dict]:
        self._last_now = now
        d = self.diurnal(now)
        out = []
        for r in self.resources:
            if r.running:
                noise = self._rng.uniform(1 - NOISE, 1 + NOISE)
                records_in = int(r.base_records_per_sample * r.records_multiplier * d * noise)
                records_out = int(records_in * RECORDS_OUT_RATIO)
                status, units, since = "RUNNING", r.units, r.running_since
            else:
                records_in = records_out = 0
                status, units, since = "STOPPED", 0.0, None
            out.append(
                {
                    "resource_id": r.resource_id,
                    "event_ts": now,
                    "source": "SIM",
                    "resource_name": r.resource_name,
                    "resource_type": r.resource_type,
                    "team": r.team,
                    "units": units,
                    "unit": r.unit,
                    "unit_price_usd_per_hour": r.unit_price_usd_per_hour,
                    "records_in": records_in,
                    "records_out": records_out,
                    "status": status,
                    "running_since": since,
                }
            )
        return out

    def trigger(self, scenario: str) -> str:
        if scenario not in SCENARIOS:
            raise ValueError(f"unknown scenario {scenario!r}; expected one of {sorted(SCENARIOS)}")
        r = self._by_id[SCENARIOS[scenario]]
        if not r.running:  # re-arm a resource stopped by an earlier demo run
            r.running = True
            r.running_since = self._last_now or datetime.now(timezone.utc)
        if scenario == "forgotten-dev-cluster":
            r.units, r.records_multiplier = r.base_units, 0.0
        elif scenario == "runaway-autoscale":
            r.units, r.records_multiplier = r.base_units * 6, 1.0
        elif scenario == "nightly-batch":
            r.units, r.records_multiplier = r.base_units * 5, 5.0
        return r.resource_id

    def apply_action(self, action: dict) -> None:
        if action.get("source") != "SIM" or action.get("result") != "DONE":
            return
        r = self._by_id.get(action.get("resource_id"))
        if r is None:
            return
        kind = action.get("action")
        if kind == "STOP_STATEMENT":
            r.running = False
            r.running_since = None
        elif kind == "SCALE_DOWN":
            r.units = r.base_units
        # NOTIFY_OWNER / NONE: nothing to change in the simulated resource.

    def registry_records(self, now: datetime) -> list[dict]:
        return [
            {
                "resource_id": r.resource_id,
                "resource_name": r.resource_name,
                "resource_type": r.resource_type,
                "source": "SIM",
                "owner": r.owner,
                "team": r.team,
                "env": r.env,
                "expected_pattern": r.expected_pattern,
                "action_allowlisted": True,
                "updated_at": now,
            }
            for r in self.resources
        ]
