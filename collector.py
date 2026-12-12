"""Real Confluent Flink statements -> costguard_resources + costguard_usage, every COLLECTOR_INTERVAL_S.

    python collector.py           run forever
    python collector.py --once    one collection cycle, then exit

Tracks every RUNNING statement in the environment except CostGuard's own (costguard-) and
SQL-workspace ones (workspace-). One statement = 1 CFU at CFU_PRICE_USD_PER_HOUR. A statement
that stops (or disappears) gets one final STOPPED record so its live burn drops to $0.
"""
import argparse
import sys
import time
from datetime import datetime, timezone

from costguard.collector_logic import (
    resource_id_for,
    should_track,
    statement_to_resource,
    statement_to_usage,
    stopped_usage,
)

METRICS_MINUTES = 5


def _log(msg: str) -> None:
    print(f"[collector {datetime.now(timezone.utc):%H:%M:%S}] {msg}", flush=True)


class Collector:
    def __init__(self, flink, metrics, resources_producer, usage_producer, cfu_price: float,
                 allowlist_prefixes: list[str]):
        self.flink, self.metrics = flink, metrics
        self.resources, self.usage = resources_producer, usage_producer
        self.cfu_price, self.allowlist = cfu_price, allowlist_prefixes
        self.tracked: set[str] = set()  # names RUNNING at the previous tick

    def tick(self, now: datetime) -> list[dict]:
        """One cycle. Returns the usage records produced."""
        stmts = [s for s in self.flink.list_statements() if should_track(s)]
        names = [s["name"] for s in stmts]
        for s in stmts:
            self.resources.send(resource_id_for(s["name"]),
                                statement_to_resource(s, self.allowlist, now))
        if stmts:
            self.resources.flush()

        usage: list[dict] = []
        try:
            pools = [p for p in {(s.get("spec") or {}).get("compute_pool_id") for s in stmts} if p]
            records = self.metrics.records_by_statement(names, minutes=METRICS_MINUTES, pool_ids=pools, now=now)
        except Exception as e:  # noqa: BLE001 — unknown counts are skipped, never reported as 0 (fake IDLE)
            print(f"metrics query failed, usage skipped this cycle: {e}", file=sys.stderr, flush=True)
        else:
            usage = [statement_to_usage(s, records.get(s["name"], (0, 0)), now, self.cfu_price) for s in stmts]
        usage += [stopped_usage(n, now, self.cfu_price) for n in sorted(self.tracked - set(names))]
        for u in usage:
            self.usage.send(u["resource_id"], u)
        if usage:
            self.usage.flush()
        self.tracked = set(names)
        return usage


def main() -> int:
    from costguard.config import get_settings
    from costguard.confluent_api import FlinkApi, MetricsApi
    from costguard.kafka_io import AvroProducer

    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--once", action="store_true", help="run one cycle and exit")
    args = ap.parse_args()

    s = get_settings()
    c = Collector(FlinkApi(s), MetricsApi(s), AvroProducer(s, "costguard_resources"),
                  AvroProducer(s, "costguard_usage"), s.cfu_price_usd_per_hour, s.allowlist_prefixes)
    _log(f"every {s.collector_interval_s}s; ${s.cfu_price_usd_per_hour}/CFU-h; allowlist {s.allowlist_prefixes}")
    try:
        while True:
            started = time.monotonic()
            try:
                usage = c.tick(datetime.now(timezone.utc))
                _log(", ".join(f"{u['resource_name']} {u['status']} in={u['records_in']} out={u['records_out']}"
                               for u in usage) or "no running statements")
            except Exception as e:  # noqa: BLE001 — keep collecting across transient API/broker errors
                print(f"cycle failed: {e!r}", file=sys.stderr, flush=True)
            if args.once:
                return 0
            time.sleep(max(0.0, s.collector_interval_s - (time.monotonic() - started)))
    except KeyboardInterrupt:
        return 0


if __name__ == "__main__":
    sys.exit(main())
