from __future__ import annotations

import hashlib
from collections import defaultdict, deque
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

from dsp.governance.privacy import PrivacyGuard
from dsp.models import AggType, FeatureGroupSpec, UserEvent
from dsp.observability.metrics import MetricsRegistry
from dsp.registry.loader import FeatureRegistry
from dsp.stores.olap_store import OlapStore
from dsp.stores.online_store import OnlineStore
from dsp.streaming.backpressure import BoundedBackpressureBuffer, DLQRecord


@dataclass
class PartialAggregate:
    count: int = 0
    total: float = 0.0
    maximum: float | None = None

    def add(self, value: float) -> None:
        self.count += 1
        self.total += value
        if self.maximum is None or value > self.maximum:
            self.maximum = value

    def merge(self, other: "PartialAggregate") -> None:
        self.count += other.count
        self.total += other.total
        if other.maximum is not None:
            if self.maximum is None or other.maximum > self.maximum:
                self.maximum = other.maximum

    def finalize(self, agg: AggType) -> float | int:
        if agg == AggType.COUNT:
            return self.count
        if agg == AggType.SUM:
            return round(self.total, 4)
        if agg == AggType.MAX:
            return round(self.maximum or 0.0, 4)
        if agg == AggType.AVG:
            return round(self.total / self.count, 4) if self.count > 0 else 0.0
        raise ValueError(f"Unsupported agg: {agg}")


class PartitionedStreamEngine:
    """Simulates Flink-style partitioned stateful stream processing with:
      1. Automatic PII pseudonymization before state & storage writes.
      2. Dynamic Two-Phase Salted Aggregation for hot-key skew mitigation.
      3. Sliding window eviction + late-event watermark handling.
      4. Dual-write materialization to Online Store (low-latency) & OLAP Store.
    """

    def __init__(
        self,
        registry: FeatureRegistry,
        privacy: PrivacyGuard,
        online_store: OnlineStore,
        olap_store: OlapStore,
        metrics: MetricsRegistry | None = None,
        num_partitions: int = 8,
        max_buffer_size: int = 10000,
        enable_salting: bool = True,
    ) -> None:
        self.registry = registry
        self.privacy = privacy
        self.online_store = online_store
        self.olap_store = olap_store
        self.metrics = metrics or MetricsRegistry()
        self.num_partitions = num_partitions
        self.enable_salting = enable_salting
        self.buffer = BoundedBackpressureBuffer(max_size=max_buffer_size)

        self.partition_event_counts: list[int] = [0] * num_partitions
        self._window_state: dict[tuple[str, str, str], deque[tuple[datetime, float]]] = defaultdict(deque)
        self._key_hits: dict[str, int] = defaultdict(int)
        self._salt_counter: int = 0

    def _partition_for(self, routing_key: str) -> int:
        if "#salt_" in routing_key:
            base_key, salt_str = routing_key.split("#salt_", 1)
            base_digest = hashlib.md5(base_key.encode("utf-8")).digest()
            base_part = int.from_bytes(base_digest[:4], "big") % self.num_partitions
            return (base_part + int(salt_str)) % self.num_partitions
        digest = hashlib.md5(routing_key.encode("utf-8")).digest()
        return int.from_bytes(digest[:4], "big") % self.num_partitions

    def _route_key(self, entity_pseudo: str, spec: FeatureGroupSpec) -> str:
        self._key_hits[entity_pseudo] += 1
        if (
            self.enable_salting
            and spec.skew_mitigation.enabled
            and self._key_hits[entity_pseudo] >= spec.skew_mitigation.hot_key_threshold_rps
        ):
            salt = self._salt_counter % spec.skew_mitigation.salt_buckets
            self._salt_counter += 1
            self.metrics.inc("dsp_stream_salted_events_total", feature_group=spec.name)
            return f"{entity_pseudo}#salt_{salt}"
        return entity_pseudo

    def ingest(self, event: UserEvent) -> bool:
        accepted = self.buffer.push(event)
        if not accepted:
            self.metrics.inc("dsp_stream_backpressure_shed_total", domain=event.domain.value)
        return accepted

    def process_batch(self, batch_size: int = 512, now: datetime | None = None) -> dict[str, Any]:
        batch: list[UserEvent] = self.buffer.pop_batch(batch_size)
        if not batch:
            return {"processed": 0, "skew_ratio": self.partition_skew_ratio()}

        ref_time = now or datetime.now(timezone.utc)
        local_partials: dict[tuple[str, str, str], PartialAggregate] = defaultdict(PartialAggregate)
        touched_entities: dict[tuple[str, str], FeatureGroupSpec] = {}
        olap_rows: list[dict[str, Any]] = []

        for event in batch:
            specs = self.registry.match_specs_for_event(event.domain.value, event.event_type)
            if not specs:
                self.buffer.dlq.append(
                    DLQRecord(reason="no_matching_feature_group", raw_event=event.model_dump())
                )
                self.metrics.inc("dsp_stream_dlq_total", reason="no_matching_feature_group")
                continue

            entity_pseudo = self.privacy.pseudonymize(event.user_id)

            for spec in specs:
                routing_key = self._route_key(entity_pseudo, spec)
                part_id = self._partition_for(routing_key)
                self.partition_event_counts[part_id] += 1
                sanitized_payload = self.privacy.sanitize_payload(event.payload, spec.pii_fields)

                for agg_rule in spec.aggregations:
                    raw_val = sanitized_payload.get(agg_rule.field, 1.0 if agg_rule.agg == AggType.COUNT else 0.0)
                    try:
                        num_val = float(raw_val)
                    except (TypeError, ValueError):
                        self.buffer.dlq.append(
                            DLQRecord(reason=f"invalid_numeric_field:{agg_rule.field}", raw_event=event.model_dump())
                        )
                        self.metrics.inc("dsp_stream_dlq_total", reason="invalid_numeric_field")
                        continue

                    local_partials[(spec.name, routing_key, agg_rule.feature_name)].add(num_val)
                    state_key = (spec.name, entity_pseudo, agg_rule.feature_name)
                    self._window_state[state_key].append((event.event_time, num_val))

                touched_entities[(spec.name, entity_pseudo)] = spec

                if spec.storage.olap.enabled:
                    olap_rows.append(
                        {
                            "event_id": event.event_id,
                            "event_date": event.event_time.strftime("%Y-%m-%d"),
                            "event_time": event.event_time.isoformat(),
                            "domain": event.domain.value,
                            "feature_group": spec.name,
                            "entity_pseudo": entity_pseudo,
                            "event_type": event.event_type,
                            "amount": float(sanitized_payload.get("amount", sanitized_payload.get("price", 0.0)) or 0.0),
                        }
                    )

        merged_partials: dict[tuple[str, str, str], PartialAggregate] = defaultdict(PartialAggregate)
        for (spec_name, routing_key, feat_name), partial in local_partials.items():
            base_entity = routing_key.split("#salt_", 1)[0]
            merged_partials[(spec_name, base_entity, feat_name)].merge(partial)

        for (spec_name, entity_pseudo), spec in touched_entities.items():
            feature_values: dict[str, Any] = {}
            for agg_rule in spec.aggregations:
                state_key = (spec_name, entity_pseudo, agg_rule.feature_name)
                window_q = self._window_state[state_key]
                cutoff = ref_time - timedelta(seconds=agg_rule.window_seconds)
                while window_q and window_q[0][0] < cutoff:
                    window_q.popleft()

                window_agg = PartialAggregate()
                for _, v in window_q:
                    window_agg.add(v)
                feature_values[agg_rule.feature_name] = window_agg.finalize(agg_rule.agg)

            if spec.storage.online.enabled:
                self.online_store.put_features(
                    feature_group=spec.name,
                    entity_key=entity_pseudo,
                    features=feature_values,
                    ttl_seconds=spec.storage.online.ttl_seconds,
                )

        if olap_rows:
            self.olap_store.insert_events(olap_rows)

        skew_ratio = self.partition_skew_ratio()
        self.metrics.inc("dsp_stream_events_processed_total", value=len(batch))
        self.metrics.set_gauge("dsp_stream_partition_skew_ratio", skew_ratio)
        return {"processed": len(batch), "skew_ratio": skew_ratio}

    def partition_skew_ratio(self) -> float:
        total = sum(self.partition_event_counts)
        if total == 0:
            return 1.0
        avg = total / self.num_partitions
        return round(max(self.partition_event_counts) / avg, 3) if avg > 0 else 1.0
