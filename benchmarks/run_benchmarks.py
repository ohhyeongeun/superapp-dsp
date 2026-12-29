"""Executable benchmark suite for Super-App DSP.

Measures:
  1. Hot-Key Data Skew Mitigation: Naive hashing vs. Two-Phase Salted Aggregation
     on 20,000 events (85% hot-key Zipfian spike across 8 partitions).
  2. Serving API Latency & Singleflight Coalescing under concurrent hot-key storm.
  3. Circuit Breaker Degradation Latency when Online Store experiences outage.
"""

from __future__ import annotations

import json
import statistics
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

from dsp.config import PlatformConfig
from dsp.governance.privacy import PrivacyGuard
from dsp.models import Domain, OnlineFeatureRequest, UserEvent
from dsp.registry.loader import FeatureRegistry
from dsp.serving.app import DSPPlatformRuntime
from dsp.stores.olap_store import SqliteOlapStore
from dsp.stores.online_store import InMemoryOnlineStore
from dsp.streaming.engine import PartitionedStreamEngine


def bench_skew_mitigation(n_events: int = 20000) -> dict:
    reg = FeatureRegistry.from_directory(Path("registry/features"))
    now = datetime.now(timezone.utc)
    events = [
        UserEvent(
            event_id=f"b_{i}",
            domain=Domain.COMMERCE,
            event_type="product_viewed",
            user_id="hot_merchant_001" if (i % 100 < 85) else f"user_{i % 500}",
            event_time=now,
            payload={"price": 15000},
        )
        for i in range(n_events)
    ]

    out = {}
    for mode, salting in [("naive", False), ("salted_two_phase", True)]:
        engine = PartitionedStreamEngine(
            registry=reg,
            privacy=PrivacyGuard("bench-secret"),
            online_store=InMemoryOnlineStore(),
            olap_store=SqliteOlapStore(":memory:"),
            num_partitions=8,
            max_buffer_size=n_events + 100,
            enable_salting=salting,
        )
        t0 = time.perf_counter()
        for ev in events:
            engine.ingest(ev)
        res = engine.process_batch(batch_size=n_events, now=now)
        elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)
        out[mode] = {
            "events": n_events,
            "elapsed_ms": elapsed_ms,
            "throughput_eps": round(n_events / (elapsed_ms / 1000.0), 1),
            "partition_skew_ratio": res["skew_ratio"],
            "max_partition_load": max(engine.partition_event_counts),
            "min_partition_load": min(engine.partition_event_counts),
        }
    return out


def bench_serving_resilience() -> dict:
    rt = DSPPlatformRuntime(PlatformConfig(circuit_breaker_failure_threshold=3))
    assert isinstance(rt.online_store, InMemoryOnlineStore)
    pseudo = rt.privacy.pseudonymize("user_bench")
    rt.online_store.put_features(
        "commerce_live_intent", pseudo, {"commerce_events_5m": 12, "cart_value_sum_1h": 180000.0}, 3600
    )

    req = OnlineFeatureRequest(
        entity_id="user_bench",
        feature_groups=["commerce_live_intent"],
        caller_service="ads-targeting-service",
    )

    latencies = [rt.fetch_online_features(req).latency_ms for _ in range(2000)]
    latencies.sort()

    rt.online_store.inject_latency_ms = 15.0
    before_coalesced = rt.singleflight.coalesced_count
    t0 = time.perf_counter()
    with ThreadPoolExecutor(max_workers=32) as pool:
        list(pool.map(lambda _: rt.fetch_online_features(req), range(64)))
    storm_ms = round((time.perf_counter() - t0) * 1000.0, 2)
    coalesced = rt.singleflight.coalesced_count - before_coalesced

    rt.online_store.inject_latency_ms = 0.0
    rt.online_store.inject_failure = True
    for _ in range(5):
        rt.fetch_online_features(req)
    cb_latencies = [rt.fetch_online_features(req).latency_ms for _ in range(500)]
    cb_latencies.sort()

    return {
        "steady_state_2000_reqs": {
            "p50_ms": round(latencies[int(0.50 * len(latencies))], 4),
            "p95_ms": round(latencies[int(0.95 * len(latencies))], 4),
            "p99_ms": round(latencies[int(0.99 * len(latencies))], 4),
            "mean_ms": round(statistics.mean(latencies), 4),
        },
        "hotkey_storm_64_concurrent": {
            "total_wall_ms": storm_ms,
            "coalesced_requests": coalesced,
        },
        "circuit_breaker_open_500_reqs": {
            "p50_ms": round(cb_latencies[int(0.50 * len(cb_latencies))], 4),
            "p99_ms": round(cb_latencies[int(0.99 * len(cb_latencies))], 4),
            "state": rt.circuit_breakers["commerce_live_intent"].state.value,
        },
    }


def main() -> None:
    results = {
        "skew_mitigation": bench_skew_mitigation(),
        "serving_resilience": bench_serving_resilience(),
    }
    print(json.dumps(results, indent=2))
    Path("benchmarks/latest_results.json").write_text(json.dumps(results, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
