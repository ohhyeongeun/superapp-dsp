from __future__ import annotations

import json
import threading
import time
from abc import ABC, abstractmethod
from typing import Any


class OnlineStore(ABC):
    @abstractmethod
    def put_features(
        self, feature_group: str, entity_key: str, features: dict[str, Any], ttl_seconds: int
    ) -> None:
        ...

    @abstractmethod
    def get_features(self, feature_group: str, entity_key: str) -> dict[str, Any] | None:
        ...

    @abstractmethod
    def scan_group(self, feature_group: str) -> dict[str, dict[str, Any]]:
        ...


class InMemoryOnlineStore(OnlineStore):
    """Thread-safe TTL key-value Online Feature Store with fault-injection hooks."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._data: dict[tuple[str, str], tuple[dict[str, Any], float]] = {}
        self.inject_failure: bool = False
        self.inject_latency_ms: float = 0.0

    def put_features(
        self, feature_group: str, entity_key: str, features: dict[str, Any], ttl_seconds: int
    ) -> None:
        expires_at = time.monotonic() + ttl_seconds
        with self._lock:
            self._data[(feature_group, entity_key)] = (dict(features), expires_at)

    def get_features(self, feature_group: str, entity_key: str) -> dict[str, Any] | None:
        if self.inject_latency_ms > 0:
            time.sleep(self.inject_latency_ms / 1000.0)
        if self.inject_failure:
            raise ConnectionError("Simulated OnlineStore connection timeout")

        now = time.monotonic()
        with self._lock:
            entry = self._data.get((feature_group, entity_key))
            if entry is None:
                return None
            features, expires_at = entry
            if now > expires_at:
                del self._data[(feature_group, entity_key)]
                return None
            return dict(features)

    def scan_group(self, feature_group: str) -> dict[str, dict[str, Any]]:
        now = time.monotonic()
        result: dict[str, dict[str, Any]] = {}
        with self._lock:
            for (fg, entity_key), (features, expires_at) in list(self._data.items()):
                if fg != feature_group:
                    continue
                if now > expires_at:
                    del self._data[(fg, entity_key)]
                else:
                    result[entity_key] = dict(features)
        return result


class RedisOnlineStore(OnlineStore):
    """Production Redis adapter for sub-10ms online serving."""

    def __init__(self, redis_url: str) -> None:
        import redis  # type: ignore

        self._client = redis.Redis.from_url(redis_url, decode_responses=True, socket_timeout=0.05)

    @staticmethod
    def _key(feature_group: str, entity_key: str) -> str:
        return f"dsp:fg:{feature_group}:entity:{entity_key}"

    def put_features(
        self, feature_group: str, entity_key: str, features: dict[str, Any], ttl_seconds: int
    ) -> None:
        self._client.setex(self._key(feature_group, entity_key), ttl_seconds, json.dumps(features))

    def get_features(self, feature_group: str, entity_key: str) -> dict[str, Any] | None:
        raw = self._client.get(self._key(feature_group, entity_key))
        return json.loads(raw) if raw else None

    def scan_group(self, feature_group: str) -> dict[str, dict[str, Any]]:
        prefix = f"dsp:fg:{feature_group}:entity:"
        out: dict[str, dict[str, Any]] = {}
        for key in self._client.scan_iter(match=f"{prefix}*"):
            raw = self._client.get(key)
            if raw:
                out[key.removeprefix(prefix)] = json.loads(raw)
        return out
