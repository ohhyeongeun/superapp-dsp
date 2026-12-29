from pathlib import Path
from dsp.registry.loader import FeatureRegistry
from dsp.reverse_etl.sync_engine import ReverseETLEngine
from dsp.stores.online_store import InMemoryOnlineStore


def test_reverse_etl_idempotency_and_retry_dlq():
    reg = FeatureRegistry.from_directory(Path("registry/features"))
    spec = reg.get("commerce_live_intent")
    store = InMemoryOnlineStore()
    store.put_features("commerce_live_intent", "psd_high_intent", {"commerce_events_5m": 4, "cart_value_sum_1h": 120000}, 3600)
    store.put_features("commerce_live_intent", "psd_low_intent", {"commerce_events_5m": 1, "cart_value_sum_1h": 5000}, 3600)

    received = []

    def sink(dest, idem_key, payload):
        received.append((dest, idem_key, payload))

    engine = ReverseETLEngine(online_store=store, sink_transport=sink, base_backoff_seconds=0.001)
    first = engine.sync_feature_group(spec)
    assert first.synced_count == 1
    assert first.skipped_idempotent == 0
    assert first.dlq_count == 0
    assert len(received) == 1

    second = engine.sync_feature_group(spec)
    assert second.synced_count == 0
    assert second.skipped_idempotent == 1

    def broken_sink(dest, idem_key, payload):
        raise RuntimeError("Downstream 503")

    failing_engine = ReverseETLEngine(online_store=store, sink_transport=broken_sink, base_backoff_seconds=0.001)
    failed = failing_engine.sync_feature_group(spec)
    assert failed.synced_count == 0
    assert failed.dlq_count == 1
    assert len(failing_engine.dlq) == 1
