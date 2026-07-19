"""Kafka test adapter with unique consumer groups and explicit offset commits."""

from __future__ import annotations

import json
from threading import Event
from time import monotonic
from typing import Any
from uuid import uuid4

import allure
from confluent_kafka import Consumer, KafkaError, Producer

from app.settings import settings
from tests.helpers.attachments import attach_json
from tests.helpers.polling import WaitTimeout


class KafkaProbe:
    def __init__(self) -> None:
        self._bootstrap_servers = settings.kafka_bootstrap_servers

    def publish(self, topic: str, event: dict[str, Any]) -> None:
        with allure.step(f"Publish test event to {topic}"):
            attach_json(f"Kafka publish: {topic}", event)
            producer = Producer(
                {
                    "bootstrap.servers": self._bootstrap_servers,
                    "acks": "all",
                    "enable.idempotence": True,
                }
            )
            producer.produce(
                topic=topic,
                key=str(event.get("data", {}).get("order_id", "")),
                value=json.dumps(event, separators=(",", ":")),
            )
            pending = producer.flush(10)
            if pending:
                raise RuntimeError(f"Kafka did not acknowledge {pending} test message(s)")

    def wait_for_correlation(
        self,
        topic: str,
        correlation_id: str,
        timeout_seconds: float | None = None,
    ) -> dict[str, Any]:
        timeout = timeout_seconds or settings.async_timeout_seconds
        group_id = f"test-probe-{uuid4()}"
        consumer = Consumer(
            {
                "bootstrap.servers": self._bootstrap_servers,
                "group.id": group_id,
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
            }
        )
        with allure.step(f"Wait for {topic} event with correlation_id={correlation_id}"):
            try:
                consumer.subscribe([topic])
                deadline = monotonic() + timeout
                while remaining := deadline - monotonic():
                    message = consumer.poll(min(1.0, remaining))
                    if message is None:
                        continue
                    error = message.error()
                    if error is not None:
                        if error.code() == KafkaError._PARTITION_EOF:
                            continue
                        if error.code() == KafkaError.UNKNOWN_TOPIC_OR_PART:
                            Event().wait(min(0.1, remaining))
                            continue
                        raise RuntimeError(f"Kafka probe error: {error}")
                    raw = message.value()
                    if raw is None:
                        consumer.commit(message=message, asynchronous=False)
                        continue
                    payload = json.loads(raw.decode("utf-8"))
                    consumer.commit(message=message, asynchronous=False)
                    if (
                        isinstance(payload, dict)
                        and payload.get("correlation_id") == correlation_id
                    ):
                        attach_json(f"Kafka event: {topic}", payload)
                        return payload
            finally:
                consumer.close()
        raise WaitTimeout(
            f"Timed out after {timeout:.1f}s waiting for {topic} correlation {correlation_id}"
        )
