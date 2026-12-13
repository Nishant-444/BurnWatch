"""Submit every statement in a .sql file to Confluent Cloud Flink and wait for it.

Usage: python scripts/run_flink.py flink/01_tables.sql [--prefix costguard-<stem>]
"""
import argparse
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from costguard.config import Settings, get_settings  # noqa: E402
from costguard.confluent_api import FlinkApi  # noqa: E402
from costguard.sqlfiles import render_sql, split_sql  # noqa: E402

PROPERTIES = {"sql.tables.scan.idle-timeout": "30 s"}


def _statement_name(prefix: str, n: int) -> str:
    # Flink statement names: lowercase alphanumerics and hyphens only.
    return re.sub(r"[^a-z0-9-]+", "-", f"{prefix}-{n}".lower())


def placeholder_values(settings: Settings) -> dict[str, str]:
    """${NAME} values for .sql files: every setting, upper-cased like its env var."""
    return {k.upper(): str(v) for k, v in settings.model_dump().items()}


def plan_statements(text: str, prefix: str) -> list[tuple[str, str, set[str]]]:
    plan = []
    for n, sql in enumerate(split_sql(text), start=1):
        streaming = sql.lstrip().upper().startswith("INSERT")
        plan.append((_statement_name(prefix, n), sql, {"RUNNING"} if streaming else {"COMPLETED"}))
    return plan


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("sql_file", type=Path)
    ap.add_argument("--prefix")
    args = ap.parse_args()
    prefix = args.prefix or f"costguard-{args.sql_file.stem}"
    settings = get_settings()
    api = FlinkApi(settings)
    text = render_sql(args.sql_file.read_text(encoding="utf-8"), placeholder_values(settings))
    for name, sql, phases in plan_statements(text, prefix):
        api.submit_statement(name, sql, PROPERTIES)
        st = api.wait_until(name, phases)
        print(f"{name}: {st['status']['phase']}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
