from __future__ import annotations

import threading
from collections import defaultdict


class MetricsRegistry:
    """Zero-dependency thread-safe Prometheus exposition registry."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._counters: dict[tuple[str, tuple[tuple[str, str], ...]], float] = defaultdict(float)
        self._gauges: dict[tuple[str, tuple[tuple[str, str], ...]], float] = {}
        self._observations: dict[tuple[str, tuple[tuple[str, str], ...]], list[float]] = defaultdict(list)

    def inc(self, name: str, value: float = 1.0, **labels: str) -> None:
        key = (name, tuple(sorted(labels.items())))
        with self._lock:
            self._counters[key] += value

    def set_gauge(self, name: str, value: float, **labels: str) -> None:
        key = (name, tuple(sorted(labels.items())))
        with self._lock:
            self._gauges[key] = value

    def observe(self, name: str, value: float, **labels: str) -> None:
        key = (name, tuple(sorted(labels.items())))
        with self._lock:
            bucket = self._observations[key]
            bucket.append(value)
            if len(bucket) > 5000:
                del bucket[:2500]

    def get_counter(self, name: str, **labels: str) -> float:
        key = (name, tuple(sorted(labels.items())))
        with self._lock:
            return self._counters.get(key, 0.0)

    def render_prometheus(self) -> str:
        lines: list[str] = []
        with self._lock:
            for (name, labels), val in sorted(self._counters.items()):
                lines.append(f"{name}{self._fmt(labels)} {val}")
            for (name, labels), val in sorted(self._gauges.items()):
                lines.append(f"{name}{self._fmt(labels)} {val}")
            for (name, labels), vals in sorted(self._observations.items()):
                if not vals:
                    continue
                s = sorted(vals)
                p50 = s[int(0.50 * (len(s) - 1))]
                p95 = s[int(0.95 * (len(s) - 1))]
                p99 = s[int(0.99 * (len(s) - 1))]
                base_labels = dict(labels)
                lines.append(f"{name}_p50{self._fmt(tuple(sorted(base_labels.items())))} {p50:.4f}")
                lines.append(f"{name}_p95{self._fmt(tuple(sorted(base_labels.items())))} {p95:.4f}")
                lines.append(f"{name}_p99{self._fmt(tuple(sorted(base_labels.items())))} {p99:.4f}")
                lines.append(f"{name}_count{self._fmt(tuple(sorted(base_labels.items())))} {len(s)}")
        return "\n".join(lines) + "\n"

    @staticmethod
    def _fmt(labels: tuple[tuple[str, str], ...]) -> str:
        if not labels:
            return ""
        inner = ",".join(f'{k}="{v}"' for k, v in labels)
        return "{" + inner + "}"
