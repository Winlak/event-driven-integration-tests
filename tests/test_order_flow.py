"""End-to-end business flows through REST, Kafka and PostgreSQL."""

from __future__ import annotations

import pytest

from app.events import (
    TOPIC_ORDER_CREATED,
    TOPIC_PAYMENT_AUTHORIZED,
    TOPIC_PAYMENT_REJECTED,
    validate_event,
)
from tests.clients.orders_api import OrdersApiClient
from tests.factories import order_payload
from tests.helpers.database import DatabaseGateway
from tests.helpers.kafka import KafkaProbe

pytestmark = [pytest.mark.integration, pytest.mark.db]


@pytest.mark.smoke
@pytest.mark.contract
def test_authorized_order_reaches_paid_and_is_correlated_everywhere(
    api_client: OrdersApiClient,
    kafka: KafkaProbe,
    database: DatabaseGateway,
    correlation_id: str,
) -> None:
    response = api_client.create_order(order_payload(), correlation_id)

    assert response.status_code == 201
    created = response.json()
    order_id = created["order_id"]
    assert created == {"order_id": order_id, "correlation_id": correlation_id, "status": "CREATED"}

    order_event = kafka.wait_for_correlation(TOPIC_ORDER_CREATED, correlation_id)
    payment_event = kafka.wait_for_correlation(TOPIC_PAYMENT_AUTHORIZED, correlation_id)
    validate_event(order_event)
    validate_event(payment_event)

    assert order_event["version"] == payment_event["version"] == 1
    assert order_event["data"]["order_id"] == payment_event["data"]["order_id"] == order_id
    assert order_event["correlation_id"] == payment_event["correlation_id"] == correlation_id

    order = database.wait_for_order_status(order_id, "PAID")
    payments = database.fetch_payments(order_id)
    audit_rows = database.events_for_correlation(correlation_id)

    assert str(order["correlation_id"]) == correlation_id
    assert len(payments) == 1
    assert payments[0]["authorization_status"] == "AUTHORIZED"
    assert {row["event_type"] for row in audit_rows} >= {"OrderCreated", "PaymentAuthorized"}
    assert {str(row["correlation_id"]) for row in audit_rows} == {correlation_id}


@pytest.mark.smoke
def test_rejected_payment_reaches_payment_failed(
    api_client: OrdersApiClient,
    kafka: KafkaProbe,
    database: DatabaseGateway,
    correlation_id: str,
) -> None:
    response = api_client.create_order(order_payload(rejected=True), correlation_id)

    assert response.status_code == 201
    order_id = response.json()["order_id"]
    rejected_event = kafka.wait_for_correlation(TOPIC_PAYMENT_REJECTED, correlation_id)
    validate_event(rejected_event)

    assert rejected_event["event_type"] == "PaymentRejected"
    assert rejected_event["data"]["reason"] == "payment_token_declined"
    assert rejected_event["data"]["order_id"] == order_id

    order = database.wait_for_order_status(order_id, "PAYMENT_FAILED")
    payments = database.fetch_payments(order_id)

    assert order["status"] == "PAYMENT_FAILED"
    assert len(payments) == 1
    assert payments[0]["authorization_status"] == "REJECTED"
