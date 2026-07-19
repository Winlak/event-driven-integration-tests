"""REST validation tests stay at the boundary and never create domain state."""

from __future__ import annotations

import pytest

from tests.clients.orders_api import OrdersApiClient
from tests.helpers.database import DatabaseGateway

pytestmark = [pytest.mark.integration, pytest.mark.negative]


@pytest.mark.parametrize(
    "payload",
    [
        {"amount": 0, "currency": "RUB", "payment_token": "token_card_4242"},
        {"amount": 10, "currency": "EUR", "payment_token": "token_card_4242"},
        {"amount": 10, "currency": "RUB", "payment_token": "short"},
    ],
)
def test_invalid_order_is_rejected_without_side_effects(
    api_client: OrdersApiClient,
    database: DatabaseGateway,
    correlation_id: str,
    payload: dict[str, object],
) -> None:
    response = api_client.create_order(payload, correlation_id)

    assert response.status_code == 422
    assert response.json()["detail"]
    assert database.events_for_correlation(correlation_id) == []


def test_invalid_correlation_header_is_rejected(api_client: OrdersApiClient) -> None:
    response = api_client.create_order(
        {"amount": 10, "currency": "RUB", "payment_token": "token_card_4242"},
        "not-a-uuid",
    )

    assert response.status_code == 422

