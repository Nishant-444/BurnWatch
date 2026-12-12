"""Confluent Cloud REST clients: Flink SQL statements API v1."""
import time
from urllib.parse import parse_qs, urlparse

import httpx

from costguard.config import Settings


class FlinkApi:
    poll_interval_s: float = 3.0

    def __init__(self, settings: Settings, http: httpx.Client | None = None):
        self.s = settings
        self.base = (
            f"https://flink.{settings.region}.{settings.cloud}.confluent.cloud/sql/v1"
            f"/organizations/{settings.confluent_org_id}/environments/{settings.env_id}"
        )
        self.http = http or httpx.Client(timeout=30)
        self.auth = httpx.BasicAuth(settings.flink_api_key, settings.flink_api_secret)

    def _req(self, method: str, path: str, **kw) -> httpx.Response:
        r = self.http.request(method, self.base + path, auth=self.auth, **kw)
        if r.status_code >= 400:
            raise RuntimeError(f"Flink API {method} {path} -> {r.status_code}: {r.text[:500]}")
        return r

    def submit_statement(self, name: str, sql: str, properties: dict[str, str]) -> dict:
        body = {
            "name": name,
            "spec": {
                "statement": sql,
                "compute_pool_id": self.s.flink_compute_pool_id,
                "properties": {
                    "sql.current-catalog": self.s.env_id,
                    "sql.current-database": self.s.cluster_id,
                    **properties,
                },
            },
        }
        return self._req("POST", "/statements", json=body).json()

    def get_statement(self, name: str) -> dict:
        return self._req("GET", f"/statements/{name}").json()

    def wait_until(self, name: str, phases: set[str], timeout_s: int = 300) -> dict:
        deadline = time.monotonic() + timeout_s
        while True:
            st = self.get_statement(name)
            status = st.get("status") or {}
            phase = status.get("phase")
            if phase in phases:
                return st
            if phase == "FAILED":
                raise RuntimeError(f"statement {name} FAILED: {status.get('detail')}")
            if time.monotonic() > deadline:
                raise RuntimeError(f"statement {name} still {phase} after {timeout_s}s")
            time.sleep(self.poll_interval_s)

    def list_statements(self) -> list[dict]:
        out: list[dict] = []
        params: dict[str, str] = {"page_size": "100"}
        while True:
            data = self._req("GET", "/statements", params=params).json()
            out.extend(data.get("data") or [])
            nxt = (data.get("metadata") or {}).get("next") or ""
            token = parse_qs(urlparse(nxt).query).get("page_token", [""])[0]
            if not token:
                return out
            params = {"page_size": "100", "page_token": token}

    def stop_statement(self, name: str) -> None:
        self._req(
            "PATCH",
            f"/statements/{name}",
            content=b'[{"op":"replace","path":"/spec/stopped","value":true}]',
            headers={"Content-Type": "application/json-patch+json"},
        )
