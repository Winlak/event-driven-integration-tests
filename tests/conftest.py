"""Fixtures keep tests isolated by correlation ID and Kafka consumer group."""

from __future__ import annotations

from collections.abc import Generator
from uuid import uuid4

import pytest

from tests.clients.orders_api import OrdersApiClient
from tests.helpers.database import DatabaseGateway
from tests.helpers.kafka import KafkaProbe


@pytest.fixture(scope="session")
def api_client() -> Generator[OrdersApiClient, None, None]:
    client = OrdersApiClient()
    yield client
    client.close()


@pytest.fixture(scope="session")
def database() -> DatabaseGateway:
    return DatabaseGateway()


@pytest.fixture(scope="session")
def kafka() -> KafkaProbe:
    return KafkaProbe()


@pytest.fixture
def correlation_id(database: DatabaseGateway) -> Generator[str, None, None]:
    correlation = str(uuid4())
    yield correlation
    database.cleanup_correlation(correlation)
