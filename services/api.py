"""HTTP entrypoint: persists a new order and emits OrderCreated."""

from __future__ import annotations

from decimal import Decimal
from typing import Annotated, Literal
from uuid import UUID, uuid4

from fastapi import FastAPI, Header, HTTPException, status
from psycopg.types.json import Json
from pydantic import BaseModel, Field

from app.db import ensure_schema, transaction
from app.events import (
    TOPIC_DLQ,
    TOPIC_ORDER_CREATED,
    TOPIC_PAYMENT_AUTHORIZED,
    TOPIC_PAYMENT_REJECTED,
    KafkaPublisher,
    ensure_topics,
    new_event,
)

app = FastAPI(title="Orders API", version="1.0.0")


class CreateOrderRequest(BaseModel):
    amount: Decimal = Field(gt=Decimal("0"), le=Decimal("100000"), max_digits=12, decimal_places=2)
    currency: Literal["RUB", "USD"]
    payment_token: str = Field(min_length=8, max_length=128)


class OrderResponse(BaseModel):
    order_id: UUID
    correlation_id: UUID
    status: str


@app.on_event("startup")
def initialise_database() -> None:
    ensure_schema()
    ensure_topics(
        [
            TOPIC_ORDER_CREATED,
            TOPIC_PAYMENT_AUTHORIZED,
            TOPIC_PAYMENT_REJECTED,
            TOPIC_DLQ,
        ]
    )


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/orders", response_model=OrderResponse, status_code=status.HTTP_201_CREATED)
def create_order(
    payload: CreateOrderRequest,
    x_correlation_id: Annotated[UUID | None, Header()] = None,
) -> OrderResponse:
    order_id = uuid4()
    correlation_id = x_correlation_id or uuid4()
    event = new_event(
        "OrderCreated",
        str(correlation_id),
        {
            "order_id": str(order_id),
            "amount": float(payload.amount),
            "currency": payload.currency,
            "payment_token": payload.payment_token,
        },
    )
    with transaction() as connection:
        connection.execute(
            """
            INSERT INTO orders (order_id, correlation_id, amount, currency, payment_token, status)
            VALUES (%s, %s, %s, %s, %s, 'CREATED')
            """,
            (order_id, correlation_id, payload.amount, payload.currency, payload.payment_token),
        )
        connection.execute(
            """
            INSERT INTO event_audit (topic, event_type, event_id, correlation_id, order_id, payload)
            VALUES (%s, %s, %s, %s, %s, %s)
            """,
            (
                TOPIC_ORDER_CREATED,
                event["event_type"],
                event["event_id"],
                correlation_id,
                order_id,
                Json(event),
            ),
        )
    publisher = KafkaPublisher()
    try:
        publisher.publish(TOPIC_ORDER_CREATED, event)
    finally:
        publisher.close()
    return OrderResponse(order_id=order_id, correlation_id=correlation_id, status="CREATED")


@app.get("/orders/{order_id}", response_model=OrderResponse)
def get_order(order_id: UUID) -> OrderResponse:
    from app.db import connect

    with connect() as connection:
        row = connection.execute(
            "SELECT order_id, correlation_id, status FROM orders WHERE order_id = %s", (order_id,)
        ).fetchone()
    if row is None:
        raise HTTPException(status_code=404, detail="Order not found")
    stored_order_id = row["order_id"]
    stored_correlation_id = row["correlation_id"]
    stored_status = row["status"]
    if not isinstance(stored_order_id, UUID):
        raise RuntimeError("Database returned an invalid order_id")
    if not isinstance(stored_correlation_id, UUID) or not isinstance(stored_status, str):
        raise RuntimeError("Database returned an invalid order representation")
    return OrderResponse(
        order_id=stored_order_id,
        correlation_id=stored_correlation_id,
        status=stored_status,
    )
