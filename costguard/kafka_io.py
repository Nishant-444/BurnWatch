"""Avro Kafka I/O against the schemas Flink registered in Schema Registry.

Flink owns every costguard_* table, so it owns the key and value schemas too. Python never
registers a schema: it serializes with the latest registered version of each subject.
"""
import sys
from collections.abc import Iterator
from datetime import datetime, timezone

from confluent_kafka import Consumer, Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer, AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

from costguard.config import Settings

# Topic -> key column (Flink names the key record's single field after the PK/distribution column).
KEY_FIELDS: dict[str, str] = {
    "costguard_usage": "resource_id",
    "costguard_resources": "resource_id",
    "costguard_resource_state": "resource_id",
    "costguard_anomalies": "anomaly_id",
    "costguard_incidents": "incident_id",
    "costguard_decisions": "incident_id",
    "costguard_actions": "incident_id",
    "costguard_suppressions": "resource_id",
    "costguard_sim_commands": "command_id",
}

_SERDE_CONF = {"auto.register.schemas": False, "use.latest.version": True}


def key_record(topic: str, key: str) -> dict:
    return {KEY_FIELDS[topic]: key}


def to_avro_ts(dt: datetime | None) -> datetime | None:
    """Tz-aware UTC datetime for an Avro timestamp-millis field (Flink TIMESTAMP_LTZ(3)).

    A naive datetime is taken to already be UTC.
    """
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def prepare_value(value: dict) -> dict:
    """Normalize every datetime in a record to tz-aware UTC before serialization."""
    return {k: to_avro_ts(v) if isinstance(v, datetime) else v for k, v in value.items()}


def kafka_conf(settings: Settings) -> dict:
    return {
        "bootstrap.servers": settings.kafka_bootstrap,
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": settings.kafka_api_key,
        "sasl.password": settings.kafka_api_secret,
    }


def sr_client(settings: Settings) -> SchemaRegistryClient:
    return SchemaRegistryClient(
        {"url": settings.sr_url, "basic.auth.user.info": f"{settings.sr_api_key}:{settings.sr_api_secret}"}
    )


class AvroProducer:
    def __init__(self, settings: Settings, topic: str):
        if topic not in KEY_FIELDS:
            raise KeyError(f"unknown costguard topic {topic!r}")
        self.topic = topic
        client = sr_client(settings)
        self._key_ser = AvroSerializer(client, schema_str=None, conf=dict(_SERDE_CONF))
        self._value_ser = AvroSerializer(client, schema_str=None, conf=dict(_SERDE_CONF))
        self._producer = Producer(kafka_conf(settings))
        self._errors: list[str] = []

    def _on_delivery(self, err, msg) -> None:
        if err is not None:
            self._errors.append(str(err))

    def send(self, key: str, value: dict) -> None:
        k = self._key_ser(key_record(self.topic, key), SerializationContext(self.topic, MessageField.KEY))
        v = self._value_ser(prepare_value(value), SerializationContext(self.topic, MessageField.VALUE))
        self._producer.produce(self.topic, key=k, value=v, on_delivery=self._on_delivery)
        self._producer.poll(0)

    def flush(self) -> None:
        self._producer.flush(30)
        if self._errors:
            errors, self._errors = self._errors, []
            raise RuntimeError(f"{len(errors)} delivery error(s) on {self.topic}: {errors[0]}")


def consume(settings: Settings, topic: str, group_id: str, from_beginning: bool = False) -> Iterator[dict]:
    """Yield value dicts from `topic` forever. Tombstones (upsert deletes) are skipped."""
    deser = AvroDeserializer(sr_client(settings))
    consumer = Consumer(
        {
            **kafka_conf(settings),
            "group.id": group_id,
            "auto.offset.reset": "earliest" if from_beginning else "latest",
            "enable.auto.commit": True,
        }
    )
    consumer.subscribe([topic])
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"consume {topic}: {msg.error()}", file=sys.stderr, flush=True)
                continue
            if msg.value() is None:
                continue
            value = deser(msg.value(), SerializationContext(topic, MessageField.VALUE))
            if value is not None:
                yield value
    finally:
        consumer.close()
