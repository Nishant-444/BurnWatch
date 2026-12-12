import json

import httpx
import pytest

from costguard.config import Settings
from costguard.lightning import LightningClient, QueryResult, build_query_body, rows_from_response
from tests.conftest import REQUIRED

QUERY_URL = "https://sql.us-east-1.aws.confluent.cloud/query/v1"


def payload(columns, data):
    return {
        "api_version": "query/v1",
        "kind": "Statement",
        "result": {
            "result_format": "JSON",
            "schema": {"columns": [{"name": n, "type": {"type": t, "nullable": True}} for n, t in columns]},
            "data": data,
        },
    }


def make_client(handler, sleeps=None):
    s = Settings(_env_file=None, **REQUIRED)
    sleep = (lambda secs: sleeps.append(secs)) if sleeps is not None else (lambda secs: None)
    return LightningClient(s, http=httpx.Client(transport=httpx.MockTransport(handler)), sleep=sleep)


def test_build_query_body_shape():
    assert build_query_body("env-1", "lkc-1", "SELECT 1", 7) == {
        "catalog_name": "env-1",
        "database_name": "lkc-1",
        "query": "SELECT 1",
        "options": {"max_result_rows": 7, "result_format": "JSON"},
    }


def test_rows_from_response_zips_columns():
    p = payload([("resource_id", "VARCHAR"), ("team", "VARCHAR")], [["r1", "data"], ["r2", "ml"]])
    assert rows_from_response(p) == [
        {"resource_id": "r1", "team": "data"},
        {"resource_id": "r2", "team": "ml"},
    ]


def test_rows_from_response_coerces_json_string_values():
    p = payload(
        [("cost", "DOUBLE"), ("n", "BIGINT"), ("ok", "BOOLEAN"), ("name", "VARCHAR"), ("gone", "DOUBLE")],
        [["4.5", "12", "true", "x", None]],
    )
    assert rows_from_response(p) == [{"cost": 4.5, "n": 12, "ok": True, "name": "x", "gone": None}]


def test_rows_from_response_empty_result():
    assert rows_from_response(payload([("a", "VARCHAR")], [])) == []
    assert rows_from_response({"result": {"schema": {"columns": []}}}) == []


def test_query_200_sends_auth_and_body():
    seen = []

    def handler(req):
        seen.append(req)
        return httpx.Response(200, json=payload([("a", "VARCHAR")], [["1"]]))

    res = make_client(handler).query("SELECT a FROM t", max_rows=3)
    assert res == QueryResult(rows=[{"a": "1"}], ready=True)
    req = seen[0]
    assert req.method == "POST" and str(req.url) == QUERY_URL
    assert req.headers["authorization"].startswith("Basic ")
    assert json.loads(req.content) == build_query_body("env-0mxq86", "lkc-v79zovn", "SELECT a FROM t", 3)


def test_query_404_returns_empty_and_flags_not_ready():
    res = make_client(lambda req: httpx.Response(404, json={"errors": []})).query("SELECT * FROM t")
    assert res == QueryResult(rows=[], ready=False)


def test_query_429_retries_once():
    calls, sleeps = [], []

    def handler(req):
        calls.append(req)
        if len(calls) == 1:
            return httpx.Response(429)
        return httpx.Response(200, json=payload([("a", "VARCHAR")], [["x"]]))

    res = make_client(handler, sleeps).query("SELECT a FROM t")
    assert res == QueryResult(rows=[{"a": "x"}], ready=True)
    assert len(calls) == 2 and sleeps == [1]


def test_query_429_twice_returns_not_ready():
    calls = []

    def handler(req):
        calls.append(req)
        return httpx.Response(429)

    assert make_client(handler).query("SELECT a FROM t") == QueryResult(rows=[], ready=False)
    assert len(calls) == 2


def test_query_other_errors_raise():
    with pytest.raises(httpx.HTTPStatusError):
        make_client(lambda req: httpx.Response(400, json={"errors": []})).query("SELEC")


def test_query_202_polls_and_downloads():
    status_path = "/query/v1/jobs/env-0mxq86/lkc-v79zovn/t/st-1/status"
    polls, downloads = [], []
    cols = [("a", "VARCHAR"), ("n", "INTEGER")]

    def handler(req):
        if req.method == "POST":
            return httpx.Response(202, headers={"Location": status_path},
                                  json={"result": {"statement_id": "st-1"}})
        if req.url.path == status_path:
            polls.append(req)
            assert req.headers["authorization"].startswith("Basic ")
            if len(polls) == 1:
                return httpx.Response(200, json={"kind": "JobStatus", "result": {"state": "RUNNING", "result_urls": []}})
            return httpx.Response(200, json={"kind": "JobStatus", "result": {
                "state": "SUCCEEDED",
                "result_urls": ["https://s3.example/part-1?sig=a", "https://s3.example/part-2?sig=b"]}})
        downloads.append(req)
        assert "authorization" not in req.headers
        part = req.url.path[-1]
        return httpx.Response(200, json=payload(cols, [[f"p{part}", part]]))

    res = make_client(handler).query("SELECT a, n FROM t")
    assert polls[0].url.host == "sql.us-east-1.aws.confluent.cloud"
    assert len(polls) == 2 and len(downloads) == 2
    assert res == QueryResult(rows=[{"a": "p1", "n": 1}, {"a": "p2", "n": 2}], ready=True)


def test_query_202_failed_job_raises():
    def handler(req):
        if req.method == "POST":
            return httpx.Response(202, headers={"Location": "/query/v1/jobs/e/c/t/s/status"}, json={})
        return httpx.Response(200, json={"result": {"state": "FAILED", "result_urls": []},
                                         "errors": [{"code": "FE_STATEMENT_FAILED", "detail": "boom"}]})

    with pytest.raises(RuntimeError, match="boom"):
        make_client(handler).query("SELECT a FROM t")
