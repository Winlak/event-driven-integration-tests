"""Thin HTTP adapter: API calls are readable and automatically attached to Allure."""

from __future__ import annotations

from typing import Any

import allure
import httpx

from app.settings import settings
from tests.helpers.attachments import attach_json


class OrdersApiClient:
    def __init__(self) -> None:
        self._client = httpx.Client(base_url=settings.api_base_url, timeout=10.0)

    def close(self) -> None:
        self._client.close()

    def create_order(self, payload: dict[str, Any], correlation_id: str) -> httpx.Response:
        with allure.step("POST /orders"):
            attach_json(
                "HTTP request: POST /orders",
                {"headers": {"X-Correlation-Id": correlation_id}, "body": payload},
            )
            response = self._client.post(
                "/orders",
                json=payload,
                headers={"X-Correlation-Id": correlation_id},
            )
            attach_json(
                "HTTP response: POST /orders",
                {"status_code": response.status_code, "body": response.json()},
            )
            return response

    def get_order(self, order_id: str) -> httpx.Response:
        with allure.step(f"GET /orders/{order_id}"):
            response = self._client.get(f"/orders/{order_id}")
            attach_json(
                "HTTP response: GET /orders",
                {"status_code": response.status_code, "body": response.json()},
            )
            return response
