from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any


@dataclass
class DLQRecord:
    reason: str
    raw_event: dict[str, Any]
    timestamp: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


class BoundedBackpressureBuffer:
    """Protects stream workers from OOM by capping in-flight event queues.

    When queue utilization exceeds high_watermark, new low-priority or overflow
    records are deterministically shed to DLQ for replay rather than crashing workers.
    """

    def __init__(self, max_size: int = 10000, high_watermark_ratio: float = 0.85) -> None:
        self.max_size = max_size
        self.high_watermark = int(max_size * high_watermark_ratio)
        self._queue: deque[Any] = deque()
        self.dlq: list[DLQRecord] = []
        self.shed_count: int = 0

    @property
    def size(self) -> int:
        return len(self._queue)

    @property
    def is_backpressured(self) -> bool:
        return len(self._queue) >= self.high_watermark

    def push(self, item: Any) -> bool:
        if len(self._queue) >= self.max_size:
            self.shed_count += 1
            raw = item.model_dump() if hasattr(item, "model_dump") else {"item": str(item)}
            self.dlq.append(DLQRecord(reason="backpressure_buffer_overflow", raw_event=raw))
            return False
        self._queue.append(item)
        return True

    def pop_batch(self, batch_size: int = 256) -> list[Any]:
        batch: list[Any] = []
        for _ in range(min(batch_size, len(self._queue))):
            batch.append(self._queue.popleft())
        return batch
