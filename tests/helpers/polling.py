"""Bounded polling for eventual consistency without fixed test delays."""

from __future__ import annotations

from collections.abc import Callable
from threading import Event
from time import monotonic


class WaitTimeout(AssertionError):
    pass


def wait_until[T](
    description: str,
    predicate: Callable[[], T | None],
    timeout_seconds: float,
    interval_seconds: float,
) -> T:
    deadline = monotonic() + timeout_seconds
    while True:
        result = predicate()
        if result is not None:
            return result
        remaining = deadline - monotonic()
        if remaining <= 0:
            raise WaitTimeout(f"Timed out after {timeout_seconds:.1f}s waiting for {description}")
        Event().wait(min(interval_seconds, remaining))
