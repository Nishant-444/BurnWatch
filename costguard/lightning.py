"""Lightning Tables query client (Confluent Real-Time Context Engine, query/v1).

200 -> inline rows; 202 -> poll the job status (result.state) and download each
presigned result URL (no auth header); 404 (table not set up yet) and repeated
429 -> QueryResult([], ready=False) so callers can show "warming up".
"""
import time
from dataclasses import dataclass, field
from typing import Callable
from urllib.parse import urljoin

import httpx

from costguard.config import Settings

_INT_TYPES = {"TINYINT", "SMALLINT", "INTEGER", "INT", "BIGINT"}
_FLOAT_TYPES = {"DOUBLE", "FLOAT", "REAL", "DECIMAL", "NUMERIC"}


@dataclass
class QueryResult:
    rows: list[dict] = field(default_factory=list)
    ready: bool = True


def build_query_body(env_id: str, cluster_id: str, sql: str, max_rows: int) -> dict:
    return {
        "catalog_name": env_id,
        "database_name": cluster_id,
        "query": sql,
        "options": {"max_result_rows": max_rows, "result_format": "JSON"},
    }


def _coerce(value, col_type: str):
    # JSON result format encodes scalar values as strings; restore numbers/booleans.
    if value is None or not isinstance(value, str):
        return value
    try:
        if col_type in _INT_TYPES:
            return int(value)
        if col_type in _FLOAT_TYPES:
            return float(value)
    except ValueError:
        return value
    if col_type == "BOOLEAN":
        return value.lower() == "true"
    return value


def rows_from_response(payload: dict) -> list[dict]:
    result = payload.get("result") or {}
    columns = (result.get("schema") or {}).get("columns") or []
    names = [c["name"] for c in columns]
    types = [str((c.get("type") or {}).get("type", "")).upper() for c in columns]
    return [
        {n: _coerce(v, t) for n, t, v in zip(names, types, row)}
        for row in result.get("data") or []
    ]


class LightningClient:
    POLL_INTERVAL_S = 1.0
    POLL_TIMEOUT_S = 60.0

    def __init__(self, settings: Settings, http: httpx.Client | None = None,
                 sleep: Callable[[float], None] = time.sleep):
        self.s = settings
        self.url = f"https://sql.{settings.region}.{settings.cloud}.confluent.cloud/query/v1"
        self.http = http or httpx.Client(timeout=30)
        self.auth = httpx.BasicAuth(settings.lightning_api_key, settings.lightning_api_secret)
        self.sleep = sleep

    def query(self, sql: str, max_rows: int = 500) -> QueryResult:
        body = build_query_body(self.s.env_id, self.s.cluster_id, sql, max_rows)
        r = self.http.post(self.url, json=body, auth=self.auth)
        if r.status_code == 429:
            self.sleep(1)
            r = self.http.post(self.url, json=body, auth=self.auth)
        if r.status_code in (404, 429):
            return QueryResult([], ready=False)
        r.raise_for_status()
        if r.status_code == 202:
            return QueryResult(self._await_job(r.headers["Location"]), ready=True)
        return QueryResult(rows_from_response(r.json()), ready=True)

    def _await_job(self, location: str) -> list[dict]:
        status_url = urljoin(self.url, location)
        deadline = time.monotonic() + self.POLL_TIMEOUT_S
        while True:
            r = self.http.get(status_url, auth=self.auth)
            r.raise_for_status()
            payload = r.json()
            result = payload.get("result") or {}
            state = result.get("state")
            if state == "SUCCEEDED":
                rows = []
                for url in result.get("result_urls") or []:
                    part = self.http.get(url)  # presigned storage URL: must not carry auth
                    part.raise_for_status()
                    rows.extend(rows_from_response(part.json()))
                return rows
            if state == "FAILED":
                detail = "; ".join(e.get("detail") or e.get("title") or "" for e in payload.get("errors") or [])
                raise RuntimeError(f"Lightning query failed: {detail or 'unknown error'}")
            if time.monotonic() > deadline:
                raise TimeoutError(f"Lightning query still {state} after {self.POLL_TIMEOUT_S}s")
            self.sleep(self.POLL_INTERVAL_S)
