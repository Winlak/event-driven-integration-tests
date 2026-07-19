"""Environment-backed configuration shared by the SUT and test framework."""

from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class Settings:
    app_env: str
    database_dsn: str
    kafka_bootstrap_servers: str
    api_base_url: str
    async_timeout_seconds: float
    poll_interval_seconds: float

    @classmethod
    def from_env(cls) -> Settings:
        return cls(
            app_env=os.getenv("APP_ENV", "local"),
            database_dsn=os.getenv(
                "DATABASE_DSN", "postgresql://orders:orders@localhost:55432/orders"
            ),
            kafka_bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092"),
            api_base_url=os.getenv("API_BASE_URL", "http://localhost:18000"),
            async_timeout_seconds=float(os.getenv("ASYNC_TIMEOUT_SECONDS", "15")),
            poll_interval_seconds=float(os.getenv("POLL_INTERVAL_SECONDS", "0.2")),
        )


settings = Settings.from_env()
