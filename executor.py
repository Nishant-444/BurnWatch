"""Act on human decisions: costguard_decisions -> (sim / dry-run / real stop) -> costguard_actions.

    python executor.py

Idempotent per incident_id: an incident that already has an action (in this run, or in
costguard_actions at start-up) is never acted on again. REJECT/SNOOZE produce no action
(Flink turns them into suppressions). Real stops need EXECUTE_REAL_ACTIONS=true.
"""
import sys
import threading
import time
from collections.abc import Callable, Sequence
from datetime import datetime, timezone

from burnwatch.executor_logic import ActionPlan, action_record, plan_action, sql_quote

DECISIONS_TOPIC = "costguard_decisions"
ACTIONS_TOPIC = "costguard_actions"
GROUP_ID = "costguard-executor"


def _log(msg: str) -> None:
    print(f"[executor {datetime.now(timezone.utc):%H:%M:%S}] {msg}", flush=True)


class Executor:
    def __init__(self, lightning, producer, flink, execute_real: bool, allowlist_prefixes: Sequence[str],
                 now: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
                 lookup_wait_s: float = 30.0, sleep: Callable[[float], None] = time.sleep,
                 monotonic: Callable[[], float] = time.monotonic):
        self.lightning, self.producer, self.flink = lightning, producer, flink
        self.execute_real, self.allowlist_prefixes = execute_real, list(allowlist_prefixes)
        self.now, self.lookup_wait_s, self.sleep, self.monotonic = now, lookup_wait_s, sleep, monotonic
        self.done: set[str] = set()

    def seed(self) -> None:
        """Mark every incident that already has an action as done."""
        res = self.lightning.query(f"SELECT incident_id FROM {ACTIONS_TOPIC}", max_rows=10000)
        if not res.ready:
            _log("warning: costguard_actions not queryable yet; starting with an empty done-set")
        self.done |= {r["incident_id"] for r in res.rows if r.get("incident_id")}

    def _lookup(self, table: str, key: str, value: str) -> tuple[dict | None, str]:
        """(row, problem). Retries for lookup_wait_s while the table is not queryable, the query
        fails (e.g. 429) or the row has not arrived yet (Lightning lags a few seconds).
        problem is "" when found, "not found" when queryable but absent, else the last error."""
        sql = f"SELECT * FROM {table} WHERE {key} = {sql_quote(value)}"
        deadline = self.monotonic() + self.lookup_wait_s
        delay = 1.0
        while True:
            try:
                res = self.lightning.query(sql, max_rows=10)
                if res.rows:
                    return res.rows[0], ""
                problem = "not found" if res.ready else f"{table} not queryable yet"
            except Exception as e:  # noqa: BLE001 — transient API trouble: retry, then report it
                problem = f"query failed: {e}"[:300]
            if self.monotonic() >= deadline:
                return None, problem
            self.sleep(delay)
            delay = min(delay * 2, 8.0)

    def _fail(self, decision: dict, incident: dict, action: str, detail: str) -> ActionPlan:
        """Record a visible FAILED action: an approval never disappears silently."""
        plan = ActionPlan("NONE", action, "FAILED", 0.0, detail[:500])
        self._publish(decision, incident, plan)
        return plan

    def _publish(self, decision: dict, incident: dict, plan: ActionPlan) -> None:
        self.done.add(decision["incident_id"])
        self.producer.send(decision["incident_id"], action_record(decision, incident, plan, self.now()))
        self.producer.flush()

    def handle(self, decision: dict) -> ActionPlan | None:
        iid = decision.get("incident_id")
        if not iid or iid in self.done:
            return None
        incident, problem = self._lookup("costguard_incidents", "incident_id", iid)
        if incident is None:
            if decision.get("decision") != "APPROVE":
                _log(f"incident {iid} {problem}; {decision.get('decision')} needs no action")
                return None
            what = "not found" if problem == "not found" else f"could not read it ({problem})"
            return self._fail(decision, {}, "NONE", f"incident {what}; nothing was done")
        resource = None
        if incident.get("source") == "REAL" and decision.get("decision") == "APPROVE":
            resource, problem = self._lookup("costguard_resources", "resource_id", incident["resource_id"])
            if resource is None and problem != "not found":
                plan = ActionPlan("NONE", incident.get("recommended_action") or "NONE", "BLOCKED", 0.0,
                                  f"could not read the owner registry ({problem}); nothing was done"[:500])
                self._publish(decision, incident, plan)
                return plan
        plan = plan_action(decision, incident, resource, self.execute_real,
                           allowlist_prefixes=self.allowlist_prefixes)
        if plan.result == "SKIPPED":
            return plan  # REJECT/SNOOZE: no action event; a later APPROVE may still act
        if plan.kind == "STOP_REAL":
            try:
                self.flink.stop_statement(incident["resource_name"])
            except Exception as e:  # noqa: BLE001 — any failure is recorded, never retried
                plan = ActionPlan("NONE", plan.action, "FAILED", 0.0, f"stop failed: {e}"[:500])
        self._publish(decision, incident, plan)
        return plan


def _start_heartbeat(execute_real: bool, prefixes: Sequence[str]) -> None:
    """Keep the UI's mode badge truthful (see burnwatch/executor_status.py)."""
    from burnwatch.executor_status import HEARTBEAT_S, STATUS_PATH, write_status

    def beat() -> None:
        while True:
            try:
                write_status(STATUS_PATH, execute_real, prefixes, datetime.now(timezone.utc))
            except OSError as e:
                print(f"heartbeat write failed: {e}", file=sys.stderr, flush=True)
            time.sleep(HEARTBEAT_S)

    threading.Thread(target=beat, name="heartbeat", daemon=True).start()


def main() -> int:
    from burnwatch.config import get_settings
    from burnwatch.confluent_api import FlinkApi
    from burnwatch.kafka_io import AvroProducer, consume
    from burnwatch.lightning import LightningClient

    s = get_settings()
    ex = Executor(LightningClient(s), AvroProducer(s, ACTIONS_TOPIC), FlinkApi(s), s.execute_real_actions,
                  allowlist_prefixes=s.allowlist_prefixes)
    ex.seed()
    _start_heartbeat(s.execute_real_actions, s.allowlist_prefixes)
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
