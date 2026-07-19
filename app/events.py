"""Event envelope, schema validation and Kafka publishing primitives."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast
from uuid import uuid4

from confluent_kafka import KafkaError, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic  # type: ignore[attr-defined]
from jsonschema import Draft202012Validator, FormatChecker

from app.settings import settings

TOPIC_ORDER_CREATED = "orders.created"
TOPIC_PAYMENT_AUTHORIZED = "payments.authorized"
TOPIC_PAYMENT_REJECTED = "payments.rejected"
TOPIC_DLQ = "orders.dlq"

SCHEMA_BY_EVENT_TYPE = {
    "OrderCreated": "order-created.json",
    "PaymentAuthorized": "payment-authorized.json",
    "PaymentRejected": "payment-rejected.json",
}
SCHEMA_DIRECTORY = Path(__file__).resolve().parent.parent / "schemas"


def utc_now() -> str:
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")


def new_event(event_type: str, correlation_id: str, data: dict[str, Any]) -> dict[str, Any]:
    return {
        "event_id": str(uuid4()),
        "event_type": event_type,
        "correlation_id": correlation_id,
        "occurred_at": utc_now(),
        "version": 1,
        "data": data,
    }


def load_schema(event_type: str) -> dict[str, Any]:
    try:
        schema_file = SCHEMA_BY_EVENT_TYPE[event_type]
    except KeyError as error:
        raise ValueError(f"Unsupported event_type: {event_type}") from error
    schema = json.loads((SCHEMA_DIRECTORY / schema_file).read_text(encoding="utf-8"))
    if not isinstance(schema, dict):
        raise ValueError(f"Schema {schema_file} must contain an object")
    return cast(dict[str, Any], schema)


def validate_event(event: dict[str, Any]) -> None:
    event_type = event.get("event_type")
    if not isinstance(event_type, str):
        raise ValueError("event_type must be a string")
    validator = Draft202012Validator(load_schema(event_type), format_checker=FormatChecker())
    errors = sorted(validator.iter_errors(event), key=lambda item: list(item.path))
    if errors:
        raise ValueError("; ".join(error.message for error in errors))


def ensure_topics(topics: list[str]) -> None:
    """Create the known local topics before consumers subscribe to them."""
    admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap_servers})
    futures = admin.create_topics(
        [NewTopic(topic, num_partitions=1, replication_factor=1) for topic in topics]
    )
    for topic, future in futures.items():
        try:
            future.result(10)
        except KafkaException as error:
            kafka_error = error.args[0]
            if (
                isinstance(kafka_error, KafkaError)
                and kafka_error.code() == KafkaError.TOPIC_ALREADY_EXISTS
            ):
                continue
            raise RuntimeError(f"Unable to create Kafka topic {topic}: {error}") from error


class KafkaPublisher:
    """Synchronous delivery acknowledgement keeps the sample SUT deterministic."""

    def __init__(self) -> None:
        self._producer = Producer(
            {
                "bootstrap.servers": settings.kafka_bootstrap_servers,
                "acks": "all",
                "enable.idempotence": True,
            }
        )

    def publish(self, topic: str, event: dict[str, Any]) -> None:
        payload = json.dumps(event, separators=(",", ":"), ensure_ascii=False)
        self._producer.produce(
            topic=topic,
            key=event.get("data", {}).get("order_id"),
            value=payload,
        )
        undelivered = self._producer.flush(10)
        if undelivered:
            raise RuntimeError(f"Kafka delivery timed out for {undelivered} message(s)")

    def close(self) -> None:
        self._producer.flush(5)


def to_dlq(
    publisher: KafkaPublisher,
    source_topic: str,
    raw_event: object,
    reason: str,
) -> None:
    raw_correlation = raw_event.get("correlation_id") if isinstance(raw_event, dict) else None
    correlation_id = raw_correlation if isinstance(raw_correlation, str) else str(uuid4())
    publisher.publish(
        TOPIC_DLQ,
        new_event(
            "IncomingEventRejected",
            correlation_id,
            {
                "source_topic": source_topic,
                "reason": reason,
                "original_event": raw_event,
            },
        ),
    )
