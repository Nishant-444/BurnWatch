"""Act on human decisions: costguard_decisions -> (sim / dry-run / real stop) -> costguard_actions.

    python executor.py

Idempotent per incident_id: an incident that already has an action (in this run, or in
costguard_actions at start-up) is never acted on again. REJECT/SNOOZE produce no action
(Flink turns them into suppressions). Real stops need EXECUTE_REAL_ACTIONS=true.
"""
import sys
import time
from collections.abc import Callable
from datetime import datetime, timezone

from costguard.executor_logic import ActionPlan, action_record, plan_action, sql_quote

DECISIONS_TOPIC = "costguard_decisions"
ACTIONS_TOPIC = "costguard_actions"
GROUP_ID = "costguard-executor"


def _log(msg: str) -> None:
    print(f"[executor {datetime.now(timezone.utc):%H:%M:%S}] {msg}", flush=True)


class Executor:
    def __init__(self, lightning, producer, flink, execute_real: bool,
                 now: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
                 lookup_wait_s: float = 30.0, sleep: Callable[[float], None] = time.sleep):
        self.lightning, self.producer, self.flink = lightning, producer, flink
        self.execute_real = execute_real
        self.now, self.lookup_wait_s, self.sleep = now, lookup_wait_s, sleep
        self.done: set[str] = set()

    def seed(self) -> None:
        """Mark every incident that already has an action as done."""
        res = self.lightning.query(f"SELECT incident_id FROM {ACTIONS_TOPIC}", max_rows=10000)
        if not res.ready:
            _log("warning: costguard_actions not queryable yet; starting with an empty done-set")
        self.done |= {r["incident_id"] for r in res.rows if r.get("incident_id")}

    def _lookup(self, table: str, key: str, value: str, wait_s: float) -> dict | None:
        sql = f"SELECT * FROM {table} WHERE {key} = {sql_quote(value)}"
        deadline = time.monotonic() + wait_s
        while True:
            res = self.lightning.query(sql, max_rows=10)
            if res.rows:
                return res.rows[0]
            if time.monotonic() >= deadline:
                return None
            self.sleep(2.0)

    def handle(self, decision: dict) -> ActionPlan | None:
        iid = decision.get("incident_id")
        if not iid or iid in self.done:
            return None
        incident = self._lookup("costguard_incidents", "incident_id", iid, self.lookup_wait_s)
        if incident is None:
            _log(f"incident {iid} not found; decision ignored")
            return None
        resource = self._lookup("costguard_resources", "resource_id", incident["resource_id"], 0)
        plan = plan_action(decision, incident, resource, self.execute_real)
        if plan.result == "SKIPPED":
            return plan  # REJECT/SNOOZE: no action event; a later APPROVE may still act
        if plan.kind == "STOP_REAL":
            try:
                self.flink.stop_statement(incident["resource_name"])
            except Exception as e:  # noqa: BLE001 — any failure is recorded, never retried
                plan = ActionPlan("NONE", plan.action, "FAILED", 0.0, f"stop failed: {e}"[:500])
        self.done.add(iid)
        self.producer.send(iid, action_record(decision, incident, plan, self.now()))
        self.producer.flush()
        return plan


def main() -> int:
    from costguard.config import get_settings
    from costguard.confluent_api import FlinkApi
    from costguard.kafka_io import AvroProducer, consume
    from costguard.lightning import LightningClient

    s = get_settings()
    ex = Executor(LightningClient(s), AvroProducer(s, ACTIONS_TOPIC), FlinkApi(s), s.execute_real_actions)
    ex.seed()
    _log(f"{len(ex.done)} incidents already acted on; real actions "
         f"{'ENABLED' if s.execute_real_actions else 'disabled (dry run)'}; allowlist {s.allowlist_prefixes}")
    try:
        for decision in consume(s, DECISIONS_TOPIC, GROUP_ID, from_beginning=True):
            try:
                plan = ex.handle(decision)
            except Exception as e:  # noqa: BLE001 — keep consuming; this decision is logged
                print(f"decision {decision.get('incident_id')} failed: {e!r}", file=sys.stderr, flush=True)
                continue
            if plan is not None:
                _log(f"{decision.get('decision')} {decision.get('incident_id')} -> "
                     f"{plan.action}/{plan.result} saved ${plan.usd_per_hour_saved:.2f}/h ({plan.detail})")
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    sys.exit(main())
