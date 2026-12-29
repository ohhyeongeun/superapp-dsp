from __future__ import annotations

import threading
import time
from dataclasses import dataclass
from enum import Enum
from typing import Callable, TypeVar

T = TypeVar("T")


class CircuitState(str, Enum):
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


class CircuitBreakerOpenError(RuntimeError):
    pass


class CircuitBreaker:
    """Per-feature-group circuit breaker for fault isolation in the serving tier."""

    def __init__(self, failure_threshold: int = 5, recovery_seconds: float = 15.0) -> None:
        self.failure_threshold = failure_threshold
        self.recovery_seconds = recovery_seconds
        self._lock = threading.Lock()
        self._state = CircuitState.CLOSED
        self._failures = 0
        self._opened_at = 0.0

    @property
    def state(self) -> CircuitState:
        with self._lock:
            if self._state == CircuitState.OPEN:
                if (time.monotonic() - self._opened_at) >= self.recovery_seconds:
                    self._state = CircuitState.HALF_OPEN
            return self._state

    def call(self, fn: Callable[[], T]) -> T:
        current = self.state
        if current == CircuitState.OPEN:
            raise CircuitBreakerOpenError("Circuit breaker is OPEN")

        try:
            result = fn()
        except Exception:
            with self._lock:
                self._failures += 1
                if self._failures >= self.failure_threshold or self._state == CircuitState.HALF_OPEN:
                    self._state = CircuitState.OPEN
                    self._opened_at = time.monotonic()
            raise
        else:
            with self._lock:
                self._failures = 0
                self._state = CircuitState.CLOSED
            return result


@dataclass
class _Flight:
    event: threading.Event
    value: object = None
    error: BaseException | None = None


class SingleflightGroup:
    """Coalesces concurrent identical hot-key reads into a single backend fetch."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._inflight: dict[str, _Flight] = {}
        self.coalesced_count: int = 0

    def do(self, key: str, fn: Callable[[], T]) -> T:
        with self._lock:
            flight = self._inflight.get(key)
            if flight is not None:
                self.coalesced_count += 1
                is_owner = False
            else:
                flight = _Flight(event=threading.Event())
                self._inflight[key] = flight
                is_owner = True

        if not is_owner:
            flight.event.wait(timeout=5.0)
            if flight.error is not None:
                raise flight.error
            return flight.value  # type: ignore[return-value]

        try:
            flight.value = fn()
            return flight.value  # type: ignore[return-value]
        except BaseException as exc:
            flight.error = exc
            raise
        finally:
            with self._lock:
                self._inflight.pop(key, None)
            flight.event.set()
