import json

import httpx

from costguard.config import Settings
from scripts.enable_lightning import LT_TOPICS, RtceApi, create_body
from tests.conftest import REQUIRED


def make_api(handler):
    s = Settings(_env_file=None, **REQUIRED)
    return RtceApi(s, http=httpx.Client(transport=httpx.MockTransport(handler)))


def test_lt_topics_are_the_six_from_the_plan():
    assert sorted(LT_TOPICS) == sorted([
        "costguard_resources", "costguard_resource_state", "costguard_incidents",
        "costguard_decisions", "costguard_actions", "costguard_suppressions"])
    assert all(1 <= len(d) <= 2048 for d in LT_TOPICS.values())


def test_create_body_shape():
    s = Settings(_env_file=None, **REQUIRED)
    assert create_body(s, "costguard_actions", "desc") == {"spec": {
        "cloud": "AWS", "region": "us-east-1",
        "environment": {"id": "env-0mxq86"}, "kafka_cluster": {"id": "lkc-v79zovn"},
        "topic_name": "costguard_actions", "description": "desc"}}


def test_enable_treats_409_as_already_enabled():
    seen = []

    def handler(req):
        seen.append(req)
        return httpx.Response(409, json={"errors": [{"detail": "exists"}]})

    assert make_api(handler).enable("costguard_actions", "d") == "already enabled"
    req = seen[0]
    assert req.method == "POST" and str(req.url) == "https://api.confluent.cloud/rtce/v1/rtce-topics"
    assert req.headers["authorization"].startswith("Basic ")
    assert json.loads(req.content)["spec"]["topic_name"] == "costguard_actions"


def test_phases_follows_pages_and_filters():
    def handler(req):
        assert req.url.params["environment"] == "env-0mxq86"
        assert req.url.params["spec.kafka_cluster"] == "lkc-v79zovn"
        if req.url.params.get("page_token") == "p2":
            return httpx.Response(200, json={"data": [
                {"spec": {"topic_name": "costguard_actions"}, "status": {"phase": "PROVISIONING"}}],
                "metadata": {"next": None}})
        nxt = str(req.url.copy_set_param("page_token", "p2"))
        return httpx.Response(200, json={"data": [
            {"spec": {"topic_name": "costguard_resources"}, "status": {"phase": "ACTIVE"}}],
            "metadata": {"next": nxt}})

    assert make_api(handler).phases() == {"costguard_resources": "ACTIVE", "costguard_actions": "PROVISIONING"}
