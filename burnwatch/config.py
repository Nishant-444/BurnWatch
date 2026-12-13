"""Environment-driven settings. Secrets come only from env / .env and are never printed."""
from functools import lru_cache
from typing import Annotated

from pydantic import field_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    kafka_bootstrap: str
    kafka_api_key: str
    kafka_api_secret: str
    sr_url: str
    sr_api_key: str
    sr_api_secret: str
    cloud_api_key: str
    cloud_api_secret: str
    flink_api_key: str
    flink_api_secret: str
    lightning_api_key: str
    lightning_api_secret: str
    confluent_org_id: str
    env_id: str = "env-0mxq86"
    cluster_id: str = "lkc-v79zovn"
    cloud: str = "aws"
    region: str = "us-east-1"
    flink_compute_pool_id: str
    cfu_price_usd_per_hour: float
    allowlist_prefixes: Annotated[list[str], NoDecode] = ["coldchain-"]
    execute_real_actions: bool = False
    decided_by: str = "demo-operator"
    sim_interval_s: int = 15
    collector_interval_s: int = 60

    @field_validator("allowlist_prefixes", mode="before")
    @classmethod
    def _split_prefixes(cls, v):
        if isinstance(v, str):
            return [p.strip() for p in v.split(",") if p.strip()]
        return v


@lru_cache
def get_settings() -> Settings:
    return Settings()
