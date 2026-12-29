from datetime import datetime, timedelta, timezone
from pathlib import Path

from dsp.governance.privacy import PrivacyGuard
from dsp.models import Domain, UserEvent
from dsp.registry.loader import FeatureRegistry
from dsp.stores.olap_store import SqliteOlapStore
from dsp.stores.online_store import InMemoryOnlineStore
from dsp.streaming.engine import PartitionedStreamEngine


def _make_engine(enable_salting: bool, max_buffer: int = 5000):
    reg = FeatureRegistry.from_directory(Path("registry/features"))
    return PartitionedStreamEngine(
        registry=reg,
        privacy=PrivacyGuard("secret"),
        online_store=InMemoryOnlineStore(),
        olap_store=SqliteOlapStore(":memory:"),
        num_partitions=8,
        max_buffer_size=max_buffer,
        enable_salting=enable_salting,
    )


def test_salted_aggregation_dramatically_reduces_hot_key_skew():
    now = datetime.now(timezone.utc)
    events = []
    for i in range(1000):
        uid = "hot_user_001" if i % 10 != 0 else f"normal_user_{i}"
        events.append(
            UserEvent(
                event_id=f"ev_{i}",
                domain=Domain.COMMERCE,
                event_type="product_viewed",
                user_id=uid,
                event_time=now,
                payload={"price": 1000},
            )
        )

    naive = _make_engine(enable_salting=False)
    salted = _make_engine(enable_salting=True)

    for ev in events:
        naive.ingest(ev)
        salted.ingest(ev)

    naive_res = naive.process_batch(batch_size=1000, now=now)
    salted_res = salted.process_batch(batch_size=1000, now=now)

    assert naive_res["skew_ratio"] > 5.0
    assert salted_res["skew_ratio"] < 2.0

    pseudo = salted.privacy.pseudonymize("hot_user_001")
    naive_feats = naive.online_store.get_features("commerce_live_intent", pseudo)
    salted_feats = salted.online_store.get_features("commerce_live_intent", pseudo)
    assert naive_feats == salted_feats
    assert salted_feats["commerce_events_5m"] == 900


def test_backpressure_buffer_sheds_overflow_to_dlq():
    engine = _make_engine(enable_salting=True, max_buffer=5)
    now = datetime.now(timezone.utc)
    accepted = 0
    for i in range(8):
        ok = engine.ingest(
            UserEvent(
                event_id=f"bp_{i}",
                domain=Domain.FINANCE,
                event_type="transfer_completed",
                user_id="u1",
                event_time=now,
                payload={"amount": 100},
            )
        )
        accepted += int(ok)

    assert accepted == 5
    assert engine.buffer.shed_count == 3
    assert len(engine.buffer.dlq) == 3


def test_sliding_window_evicts_expired_events():
    engine = _make_engine(enable_salting=True)
    t0 = datetime(2026, 12, 29, 10, 0, 0, tzinfo=timezone.utc)
    t_recent = t0 + timedelta(minutes=10)

    engine.ingest(
        UserEvent(
            event_id="old_1",
            domain=Domain.FINANCE,
            event_type="transfer_completed",
            user_id="u_win",
            event_time=t0,
            payload={"amount": 10000},
        )
    )
    engine.ingest(
        UserEvent(
            event_id="new_1",
            domain=Domain.FINANCE,
            event_type="transfer_completed",
            user_id="u_win",
            event_time=t_recent,
            payload={"amount": 25000},
        )
    )
    engine.process_batch(batch_size=10, now=t_recent)

    pseudo = engine.privacy.pseudonymize("u_win")
    feats = engine.online_store.get_features("finance_transfer_velocity", pseudo)
    assert feats["transfer_count_5m"] == 1
    assert feats["transfer_amount_sum_1h"] == 35000.0
