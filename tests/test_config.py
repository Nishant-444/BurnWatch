from costguard.config import Settings
from tests.conftest import REQUIRED


def test_allowlist_parses_comma_list(monkeypatch):
    monkeypatch.setenv("ALLOWLIST_PREFIXES", "coldchain-,demo-")
    assert Settings(_env_file=None, **REQUIRED).allowlist_prefixes == ["coldchain-", "demo-"]


def test_defaults_are_safe(monkeypatch):
    for k in ("ALLOWLIST_PREFIXES", "EXECUTE_REAL_ACTIONS", "ENV_ID", "CLUSTER_ID"):
        monkeypatch.delenv(k, raising=False)
    s = Settings(_env_file=None, **REQUIRED)
    assert s.execute_real_actions is False
    assert s.allowlist_prefixes == ["coldchain-"]
    assert s.env_id == "env-0mxq86" and s.cluster_id == "lkc-v79zovn"
