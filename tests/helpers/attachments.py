"""Allure attachments with recursive masking for potentially sensitive data."""

from __future__ import annotations

import json
from typing import Any

import allure

SENSITIVE_FIELDS = {"authorization", "password", "payment_token", "token", "secret"}


def mask_secrets(value: Any) -> Any:
    if isinstance(value, dict):
        return {
            key: "***" if key.lower() in SENSITIVE_FIELDS else mask_secrets(item)
            for key, item in value.items()
        }
    if isinstance(value, list):
        return [mask_secrets(item) for item in value]
    return value


def attach_json(name: str, value: Any) -> None:
    allure.attach(
        json.dumps(mask_secrets(value), ensure_ascii=False, indent=2, default=str),
        name=name,
        attachment_type=allure.attachment_type.JSON,
    )

