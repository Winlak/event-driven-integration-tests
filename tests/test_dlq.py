"""Contract-breaking messages are routed to the dead-letter topic."""

from __future__ import annotations

import pytest

from app.events import TOPIC_DLQ, TOPIC_ORDER_CREATED
from tests.factories import order_created_event
from tests.helpers.kafka import KafkaProbe

pytestmark = [pytest.mark.integration, pytest.mark.contract, pytest.mark.negative]


def test_invalid_order_event_is_sent_to_dlq(kafka: KafkaProbe, correlation_id: str) -> None:
    invalid_event = order_created_event(correlation_id, omit_payment_token=True)

    kafka.publish(TOPIC_ORDER_CREATED, invalid_event)
    dlq_event = kafka.wait_for_correlation(TOPIC_DLQ, correlation_id)

    assert dlq_event["event_type"] == "IncomingEventRejected"
    assert dlq_event["data"]["source_topic"] == TOPIC_ORDER_CREATED
    assert dlq_event["data"]["original_event"] == invalid_event
    assert "payment_token" in dlq_event["data"]["reason"]


def test_unknown_event_version_is_sent_to_dlq(kafka: KafkaProbe, correlation_id: str) -> None:
    unsupported_event = order_created_event(correlation_id, version=2)

    kafka.publish(TOPIC_ORDER_CREATED, unsupported_event)
    dlq_event = kafka.wait_for_correlation(TOPIC_DLQ, correlation_id)

    assert dlq_event["event_type"] == "IncomingEventRejected"
    assert dlq_event["data"]["original_event"]["version"] == 2
    assert "1 was expected" in dlq_event["data"]["reason"]

