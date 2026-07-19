"""Shared consume-loop mechanics for the two asynchronous services."""

from __future__ import annotations

import json
import logging
from collections.abc import Callable
from typing import Any

from confluent_kafka import Consumer, KafkaError, Message

from app.settings import settings

logger = logging.getLogger(__name__)

MessageHandler = Callable[[str, dict[str, Any]], None]


def run_consumer(group_id: str, topics: list[str], handler: MessageHandler) -> None:
    consumer = Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "group.id": group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe(topics)
    logger.info("consumer started", extra={"group_id": group_id, "topics": topics})
    try:
        while True:
            message = consumer.poll(1.0)
            if message is None:
                continue
            error = message.error()
            if error is not None:
                if error.code() != KafkaError._PARTITION_EOF:
                    logger.error("Kafka consumer error: %s", error)
                continue
            _handle_message(message, handler)
            consumer.commit(message=message, asynchronous=False)
    finally:
        consumer.close()


def _handle_message(message: Message, handler: MessageHandler) -> None:
    topic = message.topic()
    if topic is None:
        raise RuntimeError("Kafka message has no topic")
    value = message.value()
    if value is None:
        handler(topic, {})
        return
    try:
        payload = json.loads(value.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        handler(topic, {"unparseable_payload": value.hex()})
        return
    if not isinstance(payload, dict):
        handler(topic, {"unparseable_payload": payload})
        return
    handler(topic, payload)
