"""Simulated teams: produce usage + registry every interval; apply scenario commands and SIM actions.

    python simulator.py                       run forever
    python simulator.py --trigger <scenario>  send one scenario command and exit
"""
import argparse
import random
import sys
import threading
import time
import uuid
from datetime import datetime, timezone

from costguard.sim.catalog import SCENARIOS


def make_command(scenario: str, now: datetime) -> dict:
    if scenario not in SCENARIOS:
        raise ValueError(f"unknown scenario {scenario!r}; expected one of {sorted(SCENARIOS)}")
    return {"command_id": str(uuid.uuid4()), "command": "TRIGGER", "scenario": scenario, "issued_at": now}


def _log(msg: str) -> None:
    print(f"[simulator {datetime.now(timezone.utc):%H:%M:%S}] {msg}", flush=True)


def _watch_commands(settings, engine, lock) -> None:
    from costguard.kafka_io import consume

    for cmd in consume(settings, "costguard_sim_commands", "costguard-simulator-commands"):
        if cmd.get("command") != "TRIGGER":
            continue
        try:
            with lock:
                rid = engine.trigger(cmd.get("scenario"))
            _log(f"scenario {cmd.get('scenario')} -> {rid}")
        except ValueError as e:
            print(f"ignored command: {e}", file=sys.stderr, flush=True)


def _watch_actions(settings, engine, lock) -> None:
    from costguard.kafka_io import consume

    for action in consume(settings, "costguard_actions", "costguard-simulator-actions"):
        if action.get("source") != "SIM":
            continue
        with lock:
            engine.apply_action(action)
        _log(f"action {action.get('action')}/{action.get('result')} on {action.get('resource_id')}")


def _daemon(target, *args) -> None:
    def run():
        while True:  # keep the watcher alive across transient broker/SR errors
            try:
                target(*args)
            except Exception as e:  # noqa: BLE001
                print(f"{target.__name__} crashed: {e!r}; restarting in 5s", file=sys.stderr, flush=True)
                time.sleep(5)

    threading.Thread(target=run, name=target.__name__, daemon=True).start()


def run(settings, interval_s: int) -> None:
    from costguard.kafka_io import AvroProducer
    from costguard.sim.catalog import build_catalog
    from costguard.sim.engine import SimEngine

    engine = SimEngine(build_catalog(datetime.now(timezone.utc)), random.Random())
    lock = threading.Lock()
    usage = AvroProducer(settings, "costguard_usage")
    registry = AvroProducer(settings, "costguard_resources")
    _daemon(_watch_commands, settings, engine, lock)
    _daemon(_watch_actions, settings, engine, lock)
    _log(f"{len(engine.resources)} resources, every {interval_s}s")
    while True:
        started = time.monotonic()
        now = datetime.now(timezone.utc)
        with lock:
            records = engine.tick(now)
            resources = engine.registry_records(now)
        for r in resources:
            registry.send(r["resource_id"], r)
        for r in records:
            usage.send(r["resource_id"], r)
        try:
            registry.flush()
            usage.flush()
            burn = sum(r["units"] * r["unit_price_usd_per_hour"] for r in records)
            _log(f"sent {len(records)} usage records, burn ${burn:,.2f}/h")
        except RuntimeError as e:
            print(e, file=sys.stderr, flush=True)
        time.sleep(max(0.0, interval_s - (time.monotonic() - started)))


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--trigger", choices=sorted(SCENARIOS), help="send one scenario command and exit")
    p.add_argument("--interval", type=int, help="seconds between samples (default: SIM_INTERVAL_S)")
    args = p.parse_args(argv)

    from costguard.config import get_settings

    settings = get_settings()
    if args.trigger:
        from costguard.kafka_io import AvroProducer

        cmd = make_command(args.trigger, datetime.now(timezone.utc))
        producer = AvroProducer(settings, "costguard_sim_commands")
        producer.send(cmd["command_id"], cmd)
        producer.flush()
        print(f"sent {args.trigger} ({cmd['command_id']})")
        return 0
    try:
        run(settings, args.interval or settings.sim_interval_s)
    except KeyboardInterrupt:
        return 0
    return 0


if __name__ == "__main__":
    sys.exit(main())
