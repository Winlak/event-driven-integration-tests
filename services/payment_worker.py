"""Consumes OrderCreated and makes exactly one payment decision per order."""

from __future__ import annotations

import logging
from typing import Any
from uuid import uuid4

import psycopg
from psycopg.types.json import Json

from app.db import transaction
from app.events import (
    TOPIC_ORDER_CREATED,
    TOPIC_PAYMENT_AUTHORIZED,
    TOPIC_PAYMENT_REJECTED,
    KafkaPublisher,
    new_event,
    to_dlq,
    validate_event,
)
from services.worker import run_consumer

logger = logging.getLogger(__name__)
CONSUMER_NAME = "payment-authorizer"


def is_payment_rejected(payment_token: str) -> bool:
    """A deterministic local rule replaces a real acquirer for the test project."""
    return payment_token.startswith("decline_")


def handle_order_created(source_topic: str, event: dict[str, Any]) -> None:
    publisher = KafkaPublisher()
    try:
        try:
            validate_event(event)
            if event["event_type"] != "OrderCreated":
                raise ValueError("Payment service accepts only OrderCreated")
        except (KeyError, TypeError, ValueError) as error:
            to_dlq(publisher, source_topic, event, str(error))
            return

        try:
            output = _record_payment_once(source_topic, event)
        except (ValueError, psycopg.Error) as error:
            logger.warning("payment event rejected", extra={"error": str(error)})
            to_dlq(publisher, source_topic, event, str(error))
            return
        if output is not None:
            output_topic, output_event = output
            publisher.publish(output_topic, output_event)
    finally:
        publisher.close()


def _record_payment_once(
    source_topic: str, event: dict[str, Any]
) -> tuple[str, dict[str, Any]] | None:
    data = event["data"]
    correlation_id = event["correlation_id"]
    event_id = event["event_id"]
    order_id = data["order_id"]
    with transaction() as connection:
        order_exists = connection.execute(
            "SELECT 1 FROM orders WHERE order_id = %s", (order_id,)
        ).fetchone()
        if order_exists is None:
            raise ValueError(f"Referenced order {order_id} does not exist")
        registered = connection.execute(
            """
            INSERT INTO processed_events (event_id, consumer_name, correlation_id)
            VALUES (%s, %s, %s)
            ON CONFLICT (event_id) DO NOTHING
            RETURNING event_id
            """,
            (event_id, CONSUMER_NAME, correlation_id),
        ).fetchone()
        if registered is None:
            connection.execute(
                """
                INSERT INTO event_audit
                    (topic, event_type, event_id, correlation_id, order_id, payload)
                VALUES (%s, 'DuplicateIgnored', %s, %s, %s, %s)
                """,
                (source_topic, event_id, correlation_id, order_id, Json(event)),
            )
            logger.info("duplicate event skipped", extra={"event_id": event_id})
            return None

        connection.execute(
            """
            INSERT INTO event_audit (topic, event_type, event_id, correlation_id, order_id, payload)
            VALUES (%s, %s, %s, %s, %s, %s)
            """,
            (source_topic, event["event_type"], event_id, correlation_id, order_id, Json(event)),
        )
        rejected = is_payment_rejected(data["payment_token"])
        payment_status = "REJECTED" if rejected else "AUTHORIZED"
        inserted_payment = connection.execute(
            """
            INSERT INTO payments
                (payment_id, order_id, source_event_id, correlation_id, amount,
                 authorization_status)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (order_id) DO NOTHING
            RETURNING payment_id
            """,
            (uuid4(), order_id, event_id, correlation_id, data["amount"], payment_status),
        ).fetchone()
        if inserted_payment is None:
            logger.warning("payment already exists for order", extra={"order_id": order_id})
            return None

    if rejected:
        return (
            TOPIC_PAYMENT_REJECTED,
            new_event(
                "PaymentRejected",
                correlation_id,
                {
                    "order_id": order_id,
                    "amount": data["amount"],
                    "currency": data["currency"],
                    "reason": "payment_token_declined",
                },
            ),
        )
    return (
        TOPIC_PAYMENT_AUTHORIZED,
        new_event(
            "PaymentAuthorized",
            correlation_id,
            {
                "order_id": order_id,
                "amount": data["amount"],
                "currency": data["currency"],
            },
        ),
    )


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    run_consumer(CONSUMER_NAME, [TOPIC_ORDER_CREATED], handle_order_created)


if __name__ == "__main__":
    main()
