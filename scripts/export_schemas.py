"""Dump every costguard_* Schema Registry subject to schemas/<subject>.avsc.

Usage: python scripts/export_schemas.py [--out schemas]
"""
import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from burnwatch.config import get_settings  # noqa: E402
from burnwatch.kafka_io import sr_client  # noqa: E402


def export_schemas(client, out_dir: Path) -> list[Path]:
    out_dir.mkdir(parents=True, exist_ok=True)
    written = []
    for subject in sorted(s for s in client.get_subjects() if s.startswith("costguard_")):
        schema = json.loads(client.get_latest_version(subject).schema.schema_str)
        path = out_dir / f"{subject}.avsc"
        path.write_text(json.dumps(schema, indent=2) + "\n", encoding="utf-8")
        written.append(path)
    return written


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", type=Path, default=ROOT / "schemas")
    args = ap.parse_args()
    for path in export_schemas(sr_client(get_settings()), args.out):
        print(path.relative_to(ROOT) if path.is_relative_to(ROOT) else path)
    return 0


if __name__ == "__main__":
    sys.exit(main())
