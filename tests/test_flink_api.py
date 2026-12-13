import json

import httpx
import pytest

from burnwatch.config import Settings
from burnwatch.confluent_api import FlinkApi
from tests.conftest import REQUIRED


def make_api(handler):
    s = Settings(_env_file=None, **REQUIRED)
    return FlinkApi(s, http=httpx.Client(transport=httpx.MockTransport(handler)))


def captured_request_of(call):
    seen = []

    def handler(req):
        seen.append(req)
        return httpx.Response(200, json={"name": "n", "status": {"phase": "PENDING"}})

    call(make_api(handler))
    assert len(seen) == 1
    return seen[0]


def api_with_two_pages():
    def handler(req):
        if req.url.params.get("page_token") == "abc":
            return httpx.Response(200, json={"data": [{"name": "c"}], "metadata": {"next": ""}})
        assert req.url.params.get("page_size") == "100"
        nxt = str(req.url.copy_set_param("page_token", "abc"))
        return httpx.Response(200, json={"data": [{"name": "a"}, {"name": "b"}], "metadata": {"next": nxt}})

    return make_api(handler)


def test_stop_statement_sends_json_patch():
    req = captured_request_of(lambda api: api.stop_statement("coldchain-x"))
    assert req.method == "PATCH"
    assert req.url.path.endswith("/environments/env-0mxq86/statements/coldchain-x")
    assert req.headers["content-type"] == "application/json-patch+json"
    assert json.loads(req.content) == [{"op": "replace", "path": "/spec/stopped", "value": True}]


def test_list_statements_follows_page_token():
    assert [s["name"] for s in api_with_two_pages().list_statements()] == ["a", "b", "c"]


def test_submit_sets_catalog_database_and_pool():
    req = captured_request_of(lambda a: a.submit_statement("n", "SELECT 1", {"x": "y"}))
    assert req.url.host == "flink.us-east-1.aws.confluent.cloud"
    assert req.url.path == "/sql/v1/organizations/org-test/environments/env-0mxq86/statements"
    body = json.loads(req.content)
    assert body["name"] == "n" and body["spec"]["statement"] == "SELECT 1"
    assert body["spec"]["properties"]["sql.current-catalog"] == "env-0mxq86"
    assert body["spec"]["properties"]["sql.current-database"] == "lkc-v79zovn"
    assert body["spec"]["properties"]["x"] == "y"
    assert body["spec"]["compute_pool_id"] == "lfcp-test"
    assert req.headers["authorization"].startswith("Basic ")


def test_wait_until_raises_with_detail_on_failed():
    def handler(req):
        return httpx.Response(200, json={"name": "n", "status": {"phase": "FAILED", "detail": "boom"}})

    with pytest.raises(RuntimeError, match="boom"):
        make_api(handler).wait_until("n", {"RUNNING"}, timeout_s=5)


def test_wait_until_returns_on_target_phase():
    phases = iter(["PENDING", "RUNNING"])

    def handler(req):
        return httpx.Response(200, json={"name": "n", "status": {"phase": next(phases)}})

    api = make_api(handler)
    api.poll_interval_s = 0
    assert api.wait_until("n", {"RUNNING"}, timeout_s=5)["status"]["phase"] == "RUNNING"
