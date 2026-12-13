"""Enable Lightning Tables (RTCE topics) on Burnwatch's queryable topics and wait until ACTIVE.

Usage: python scripts/enable_lightning.py [--timeout 900]
"""
import argparse
import sys
import time
from pathlib import Path

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from burnwatch.config import Settings, get_settings  # noqa: E402

API = "https://api.confluent.cloud/rtce/v1/rtce-topics"

LT_TOPICS = {
    "costguard_resources": "Burnwatch resource catalog: owner, team, env, expected pattern, allowlist flag per resource.",
    "costguard_resource_state": "Burnwatch live cost state per resource: cost per hour, baseline, spend ratio, recent throughput.",
    "costguard_incidents": "Burnwatch incidents: cost anomalies with the streaming agent's verdict, recommended action and rationale.",
    "costguard_decisions": "Burnwatch human decisions (APPROVE, REJECT, SNOOZE) on incidents.",
    "costguard_actions": "Burnwatch executed actions and their results, with dollars per hour saved.",
    "costguard_suppressions": "Burnwatch suppressed resources (rejected or snoozed) and when the suppression ends.",
}


def create_body(s: Settings, topic: str, description: str) -> dict:
    return {"spec": {
        "cloud": s.cloud.upper(), "region": s.region,
        "environment": {"id": s.env_id}, "kafka_cluster": {"id": s.cluster_id},
        "topic_name": topic, "description": description,
    }}


class RtceApi:
    def __init__(self, settings: Settings, http: httpx.Client | None = None):
        self.s = settings
        self.http = http or httpx.Client(timeout=30)
        self.auth = httpx.BasicAuth(settings.cloud_api_key, settings.cloud_api_secret)

    def enable(self, topic: str, description: str) -> str:
        r = self.http.post(API, json=create_body(self.s, topic, description), auth=self.auth)
        if r.status_code == 409:
            return "already enabled"
        if r.is_error:
            raise RuntimeError(f"enable {topic} failed: HTTP {r.status_code} {r.text[:500]}")
        return "requested"

    def phases(self) -> dict[str, str]:
        out: dict[str, str] = {}
        url: str | None = API
        params: dict | None = {"environment": self.s.env_id, "spec.kafka_cluster": self.s.cluster_id,
                               "page_size": 100}
        while url:
            r = self.http.get(url, params=params, auth=self.auth)
            r.raise_for_status()
            body = r.json()
            for item in body.get("data") or []:
                out[item["spec"]["topic_name"]] = (item.get("status") or {}).get("phase", "UNKNOWN")
            url, params = (body.get("metadata") or {}).get("next") or None, None
        return out


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--timeout", type=int, default=900)
    args = ap.parse_args()
    api = RtceApi(get_settings())
    for topic, desc in LT_TOPICS.items():
        print(f"{topic}: {api.enable(topic, desc)}")
    deadline = time.monotonic() + args.timeout
    while True:
        phases = {t: api.phases().get(t, "MISSING") for t in LT_TOPICS}
        print("  ".join(f"{t}={p}" for t, p in phases.items()), flush=True)
        if all(p.upper() == "ACTIVE" for p in phases.values()):
            print("All Lightning Tables ACTIVE")
            return 0
        failed = {t: p for t, p in phases.items() if p.upper() in ("FAILED", "UNAVAILABLE")}
        if failed:
            print(f"Failed: {failed}", file=sys.stderr)
            return 1
        if time.monotonic() > deadline:
            print("Timed out waiting for ACTIVE", file=sys.stderr)
            return 1
        time.sleep(20)


if __name__ == "__main__":
    sys.exit(main())
