"""Read-only assertions and scoped cleanup gateway for PostgreSQL."""

from __future__ import annotations

from typing import Any

import allure
import psycopg
from psycopg.rows import dict_row

from app.settings import settings
from tests.helpers.attachments import attach_json
from tests.helpers.polling import wait_until


class DatabaseGateway:
    def _connection(self) -> psycopg.Connection[dict[str, Any]]:
        return psycopg.connect(settings.database_dsn, row_factory=dict_row)

    def fetch_order(self, order_id: str) -> dict[str, Any] | None:
        return self._fetch_one("SELECT * FROM orders WHERE order_id = %s", (order_id,))

    def fetch_payments(self, order_id: str) -> list[dict[str, Any]]:
        return self._fetch_all("SELECT * FROM payments WHERE order_id = %s", (order_id,))

    def count_processed_events(self, event_id: str) -> int:
        row = self._fetch_one(
            "SELECT COUNT(*) AS total FROM processed_events WHERE event_id = %s",
            (event_id,),
        )
        return int(row["total"]) if row else 0

    def events_for_correlation(self, correlation_id: str) -> list[dict[str, Any]]:
        return self._fetch_all(
            "SELECT topic, event_type, event_id, correlation_id, order_id, payload "
            "FROM event_audit "
            "WHERE correlation_id = %s ORDER BY audit_id",
            (correlation_id,),
        )

    def wait_for_order_status(self, order_id: str, expected_status: str) -> dict[str, Any]:
        with allure.step(f"Wait for order {order_id} status {expected_status} in PostgreSQL"):
            order = wait_until(
                f"order {order_id} to reach {expected_status}",
                lambda: self._matching_order(order_id, expected_status),
                settings.async_timeout_seconds,
                settings.poll_interval_seconds,
            )
            attach_json("SQL result: order status", order)
            return order

    def cleanup_correlation(self, correlation_id: str) -> None:
        with self._connection() as connection:
            with connection.transaction():
                connection.execute(
                    "DELETE FROM payments WHERE correlation_id = %s", (correlation_id,)
                )
                connection.execute(
                    "DELETE FROM processed_events WHERE correlation_id = %s", (correlation_id,)
                )
                connection.execute(
                    "DELETE FROM event_audit WHERE correlation_id = %s", (correlation_id,)
                )
                connection.execute(
                    "DELETE FROM orders WHERE correlation_id = %s", (correlation_id,)
                )

    def _matching_order(self, order_id: str, expected_status: str) -> dict[str, Any] | None:
        order = self.fetch_order(order_id)
        return order if order and order["status"] == expected_status else None

    def _fetch_one(self, query: str, parameters: tuple[str, ...]) -> dict[str, Any] | None:
        with self._connection() as connection:
            row = connection.execute(query, parameters).fetchone()
        return row

    def _fetch_all(self, query: str, parameters: tuple[str, ...]) -> list[dict[str, Any]]:
        with self._connection() as connection:
            rows = connection.execute(query, parameters).fetchall()
        return list(rows)
