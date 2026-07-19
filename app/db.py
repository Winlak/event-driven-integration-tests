"""Small PostgreSQL gateway used by all local services."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager

import psycopg
from psycopg.rows import dict_row

from app.settings import settings

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS orders (
    order_id UUID PRIMARY KEY,
    correlation_id UUID NOT NULL,
    amount NUMERIC(12, 2) NOT NULL CHECK (amount > 0),
    currency VARCHAR(3) NOT NULL,
    payment_token VARCHAR(128) NOT NULL,
    status VARCHAR(32) NOT NULL DEFAULT 'CREATED',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_orders_correlation_id ON orders (correlation_id);

CREATE TABLE IF NOT EXISTS payments (
    payment_id UUID PRIMARY KEY,
    order_id UUID NOT NULL UNIQUE REFERENCES orders(order_id),
    source_event_id UUID NOT NULL UNIQUE,
    correlation_id UUID NOT NULL,
    amount NUMERIC(12, 2) NOT NULL,
    authorization_status VARCHAR(16) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_payments_correlation_id ON payments (correlation_id);

CREATE TABLE IF NOT EXISTS processed_events (
    event_id UUID PRIMARY KEY,
    consumer_name VARCHAR(64) NOT NULL,
    correlation_id UUID NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_processed_events_correlation_id
    ON processed_events (correlation_id);

CREATE TABLE IF NOT EXISTS event_audit (
    audit_id BIGSERIAL PRIMARY KEY,
    topic VARCHAR(128) NOT NULL,
    event_type VARCHAR(128) NOT NULL,
    event_id UUID NOT NULL,
    correlation_id UUID NOT NULL,
    order_id UUID,
    payload JSONB NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_event_audit_correlation_id ON event_audit (correlation_id);
"""


def connect() -> psycopg.Connection[dict[str, object]]:
    return psycopg.connect(settings.database_dsn, row_factory=dict_row)


@contextmanager
def transaction() -> Iterator[psycopg.Connection[dict[str, object]]]:
    with connect() as connection:
        with connection.transaction():
            yield connection


def ensure_schema() -> None:
    with connect() as connection:
        # Services may start concurrently. A DB-level lock prevents concurrent DDL races.
        connection.execute("SELECT pg_advisory_xact_lock(8713001)")
        connection.execute(SCHEMA_SQL)
