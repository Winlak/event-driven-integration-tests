"""Idempotency checks prove retries do not create a second charge or projection."""

from __future__ import annotations

import pytest

from app.events import TOPIC_ORDER_CREATED
from tests.clients.orders_api import OrdersApiClient
from tests.factories import order_created_event, order_payload
from tests.helpers.database import DatabaseGateway
from tests.helpers.kafka import KafkaProbe
from tests.helpers.polling import wait_until

pytestmark = [pytest.mark.integration, pytest.mark.db]


@pytest.mark.smoke
def test_repeated_order_event_is_audited_but_cannot_charge_twice(
    api_client: OrdersApiClient,
    kafka: KafkaProbe,
    database: DatabaseGateway,
    correlation_id: str,
) -> None:
    response = api_client.create_order(order_payload(), correlation_id)
    assert response.status_code == 201
    order_id = response.json()["order_id"]
    original_event = kafka.wait_for_correlation(TOPIC_ORDER_CREATED, correlation_id)
    database.wait_for_order_status(order_id, "PAID")

    initial_audit_count = len(database.events_for_correlation(correlation_id))
    kafka.publish(TOPIC_ORDER_CREATED, original_event)
    wait_until(
        "duplicate event to be recorded as ignored",
        lambda: _audit_when_duplicate_is_recorded(
            database,
            correlation_id,
            initial_audit_count,
        ),
        timeout_seconds=15,
        interval_seconds=0.2,
    )

    retry_with_new_event_id = order_created_event(correlation_id, order_id=order_id)
    kafka.publish(TOPIC_ORDER_CREATED, retry_with_new_event_id)
    wait_until(
        "semantic retry to be processed once",
        lambda: database.count_processed_events(retry_with_new_event_id["event_id"]) or None,
        timeout_seconds=15,
        interval_seconds=0.2,
    )

    payments = database.fetch_payments(order_id)
    audit_types = [row["event_type"] for row in database.events_for_correlation(correlation_id)]
    assert len(payments) == 1
    assert database.count_processed_events(original_event["event_id"]) == 1
    assert database.count_processed_events(retry_with_new_event_id["event_id"]) == 1
    assert "DuplicateIgnored" in audit_types


def _audit_when_duplicate_is_recorded(
    database: DatabaseGateway,
    correlation_id: str,
    initial_audit_count: int,
) -> list[dict[str, object]] | None:
    audit_rows = database.events_for_correlation(correlation_id)
    return audit_rows if len(audit_rows) == initial_audit_count + 1 else None
