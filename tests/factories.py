"""Explicit test-data factories with unique identifiers per scenario."""

from __future__ import annotations

from typing import Any
from uuid import uuid4

from app.events import new_event


def order_payload(*, rejected: bool = False) -> dict[str, Any]:
    return {
        "amount": 1490.50,
        "currency": "RUB",
        "payment_token": "decline_card_4242" if rejected else "token_card_4242",
    }


def order_created_event(
    correlation_id: str,
    *,
    order_id: str | None = None,
    version: int = 1,
    omit_payment_token: bool = False,
) -> dict[str, Any]:
    event = new_event(
        "OrderCreated",
        correlation_id,
        {
            "order_id": order_id or str(uuid4()),
            "amount": 1490.50,
            "currency": "RUB",
            "payment_token": "token_card_4242",
        },
    )
    event["version"] = version
    if omit_payment_token:
        del event["data"]["payment_token"]
    return event

