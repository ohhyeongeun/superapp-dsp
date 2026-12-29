from __future__ import annotations

import hashlib
import time
from dataclasses import dataclass, field
from typing import Any, Callable

from dsp.models import FeatureGroupSpec
from dsp.observability.metrics import MetricsRegistry
from dsp.stores.online_store import OnlineStore


@dataclass
class SyncDeliveryRecord:
    idempotency_key: str
    destination: str
    entity_pseudo: str
    payload: dict[str, Any]
    attempt: int


@dataclass
class SyncResult:
    feature_group: str
    destination: str
    synced_count: int
    skipped_idempotent: int
    dlq_count: int
    delivered: list[SyncDeliveryRecord] = field(default_factory=list)


class ReverseETLEngine:
    """Pushes processed features/segments back into operational services.

    Guarantees:
      - At-least-once delivery with deterministic idempotency keys (safe retries).
      - Exponential backoff on transient sink failures.
      - Dead-letter queue capture after max_retries exhaustion.
    """

    def __init__(
        self,
        online_store: OnlineStore,
        metrics: MetricsRegistry | None = None,
        sink_transport: Callable[[str, str, dict[str, Any]], None] | None = None,
        base_backoff_seconds: float = 0.01,
    ) -> None:
        self.online_store = online_store
        self.metrics = metrics or MetricsRegistry()
        self.sink_transport = sink_transport or self._default_noop_sink
        self.base_backoff_seconds = base_backoff_seconds
        self._delivered_idempotency_keys: set[str] = set()
        self.dlq: list[dict[str, Any]] = []

    @staticmethod
    def _default_noop_sink(destination: str, idempotency_key: str, payload: dict[str, Any]) -> None:
        return None

    @staticmethod
    def _eval_trigger(expression: str | None, features: dict[str, Any]) -> bool:
        if not expression:
            return True
        return bool(eval(expression, {"__builtins__": {}}, dict(features)))

    @staticmethod
    def _make_idempotency_key(destination: str, entity_pseudo: str, features: dict[str, Any]) -> str:
        canonical = f"{destination}:{entity_pseudo}:{sorted(features.items())}"
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:20]

    def sync_feature_group(self, spec: FeatureGroupSpec) -> SyncResult:
        if not spec.reverse_etl.enabled or not spec.reverse_etl.destination:
            raise ValueError(f"Reverse ETL is not enabled for feature group '{spec.name}'")

        dest = spec.reverse_etl.destination
        entities = self.online_store.scan_group(spec.name)
        synced = 0
        skipped = 0
        dlq_count = 0
        delivered_records: list[SyncDeliveryRecord] = []

        for entity_pseudo, features in entities.items():
            if not self._eval_trigger(spec.reverse_etl.trigger_expression, features):
                continue

            idem_key = self._make_idempotency_key(dest, entity_pseudo, features)
            if idem_key in self._delivered_idempotency_keys:
                skipped += 1
                continue

            payload = {
                "feature_group": spec.name,
                "entity_key_pseudonym": entity_pseudo,
                "features": features,
            }
            max_attempts = spec.reverse_etl.max_retries + 1
            for attempt in range(1, max_attempts + 1):
                try:
                    self.sink_transport(dest, idem_key, payload)
                    self._delivered_idempotency_keys.add(idem_key)
                    delivered_records.append(
                        SyncDeliveryRecord(
                            idempotency_key=idem_key,
                            destination=dest,
                            entity_pseudo=entity_pseudo,
                            payload=payload,
                            attempt=attempt,
                        )
                    )
                    synced += 1
                    self.metrics.inc("dsp_reverse_etl_delivered_total", destination=dest)
                    break
                except Exception as exc:
                    if attempt == max_attempts:
                        dlq_count += 1
                        self.dlq.append(
                            {
                                "idempotency_key": idem_key,
                                "destination": dest,
                                "error": str(exc),
                                "payload": payload,
                            }
                        )
                        self.metrics.inc("dsp_reverse_etl_dlq_total", destination=dest)
                    else:
                        time.sleep(self.base_backoff_seconds * (2 ** (attempt - 1)))

        return SyncResult(
            feature_group=spec.name,
            destination=dest,
            synced_count=synced,
            skipped_idempotent=skipped,
            dlq_count=dlq_count,
            delivered=delivered_records,
        )
