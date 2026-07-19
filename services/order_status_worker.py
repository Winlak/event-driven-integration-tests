"""Consumes payment decisions and materialises the final order status."""

from __future__ import annotations

import logging
from typing import Any

from psycopg.types.json import Json

from app.db import transaction
from app.events import (
    TOPIC_PAYMENT_AUTHORIZED,
    TOPIC_PAYMENT_REJECTED,
    KafkaPublisher,
    to_dlq,
    validate_event,
)
from services.worker import run_consumer

logger = logging.getLogger(__name__)
CONSUMER_NAME = "order-status-projector"


def handle_payment_result(source_topic: str, event: dict[str, Any]) -> None:
    publisher = KafkaPublisher()
    try:
        try:
            validate_event(event)
            if event["event_type"] not in {"PaymentAuthorized", "PaymentRejected"}:
                raise ValueError("Order status service accepts payment decision events only")
        except (KeyError, TypeError, ValueError) as error:
            to_dlq(publisher, source_topic, event, str(error))
            return
        _project_status_once(source_topic, event)
    finally:
        publisher.close()


def _project_status_once(source_topic: str, event: dict[str, Any]) -> None:
    data = event["data"]
    status = "PAID" if event["event_type"] == "PaymentAuthorized" else "PAYMENT_FAILED"
    with transaction() as connection:
        registered = connection.execute(
            """
            INSERT INTO processed_events (event_id, consumer_name, correlation_id)
            VALUES (%s, %s, %s)
            ON CONFLICT (event_id) DO NOTHING
            RETURNING event_id
            """,
            (event["event_id"], CONSUMER_NAME, event["correlation_id"]),
        ).fetchone()
        if registered is None:
            logger.info("duplicate payment event skipped", extra={"event_id": event["event_id"]})
            return
        updated = connection.execute(
            """
            UPDATE orders
            SET status = %s, updated_at = NOW()
            WHERE order_id = %s AND status = 'CREATED'
            RETURNING order_id
            """,
            (status, data["order_id"]),
        ).fetchone()
        if updated is None:
            logger.warning(
                "status transition was not applied",
                extra={"order_id": data["order_id"]},
            )
            return
        connection.execute(
            """
            INSERT INTO event_audit (topic, event_type, event_id, correlation_id, order_id, payload)
            VALUES (%s, %s, %s, %s, %s, %s)
            """,
            (
                source_topic,
                event["event_type"],
                event["event_id"],
                event["correlation_id"],
                data["order_id"],
                Json(event),
            ),
        )


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    run_consumer(
        CONSUMER_NAME,
        [TOPIC_PAYMENT_AUTHORIZED, TOPIC_PAYMENT_REJECTED],
        handle_payment_result,
    )


if __name__ == "__main__":
    main()
