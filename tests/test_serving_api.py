from concurrent.futures import ThreadPoolExecutor
from fastapi.testclient import TestClient

from dsp.config import PlatformConfig
from dsp.serving.app import DSPPlatformRuntime, create_app
from dsp.stores.online_store import InMemoryOnlineStore


def test_end_to_end_ingest_serve_olap_reverse_etl_and_circuit_breaker():
    rt = DSPPlatformRuntime(PlatformConfig(circuit_breaker_failure_threshold=2, circuit_breaker_recovery_seconds=30.0))
    app = create_app(rt)
    client = TestClient(app)

    assert client.get("/healthz").status_code == 200
    assert len(client.get("/v1/registry").json()) == 3

    events = [
        {
            "event_id": f"e_comm_{i}",
            "domain": "commerce",
            "event_type": "cart_added",
            "user_id": "user_777",
            "payload": {"price": 25000},
        }
        for i in range(3)
    ]
    res_ing = client.post("/v1/events/ingest", json=events)
    assert res_ing.status_code == 200
    assert res_ing.json()["processed"] == 3

    res_serve = client.post(
        "/v1/features/online",
        json={
            "entity_id": "user_777",
            "feature_groups": ["commerce_live_intent"],
            "caller_service": "ads-targeting-service",
        },
    )
    assert res_serve.status_code == 200
    body = res_serve.json()
    assert body["served_from"] == "online_store"
    assert body["features"]["commerce_events_5m"] == 3
    assert body["features"]["cart_value_sum_1h"] == 75000.0

    res_deny = client.post(
        "/v1/features/online",
        json={
            "entity_id": "user_777",
            "feature_groups": ["finance_transfer_velocity"],
            "caller_service": "ads-targeting-service",
        },
    )
    assert res_deny.status_code == 403

    rollup = client.get("/v1/olap/rollup?domain=commerce").json()["rows"]
    assert len(rollup) == 1
    assert rollup[0]["event_count"] == 3
    assert rollup[0]["total_amount"] == 75000.0

    rev = client.post("/v1/reverse-etl/trigger/commerce_live_intent").json()
    assert rev["synced_count"] == 1

    assert isinstance(rt.online_store, InMemoryOnlineStore)
    rt.online_store.inject_failure = True
    for _ in range(3):
        fb = client.post(
            "/v1/features/online",
            json={
                "entity_id": "user_777",
                "feature_groups": ["commerce_live_intent"],
                "caller_service": "ads-targeting-service",
                "fallback_defaults": {"commerce_events_5m": -1},
            },
        )
        assert fb.status_code == 200
        assert fb.json()["served_from"] == "fallback"
        assert fb.json()["features"]["commerce_events_5m"] == -1

    assert rt.circuit_breakers["commerce_live_intent"].state.value == "open"

    metrics_text = client.get("/metrics").text
    assert "dsp_serving_requests_total" in metrics_text
    assert "dsp_serving_degraded_total" in metrics_text


def test_singleflight_coalesces_hot_key_read_storm():
    rt = DSPPlatformRuntime(PlatformConfig())
    assert isinstance(rt.online_store, InMemoryOnlineStore)
    rt.online_store.inject_latency_ms = 20.0
    pseudo = rt.privacy.pseudonymize("viral_user")
    rt.online_store.put_features("commerce_live_intent", pseudo, {"commerce_events_5m": 42}, 3600)

    from dsp.models import OnlineFeatureRequest

    req = OnlineFeatureRequest(
        entity_id="viral_user",
        feature_groups=["commerce_live_intent"],
        caller_service="ads-targeting-service",
    )

    with ThreadPoolExecutor(max_workers=16) as pool:
        results = list(pool.map(lambda _: rt.fetch_online_features(req), range(16)))

    assert all(r.features["commerce_events_5m"] == 42 for r in results)
    assert rt.singleflight.coalesced_count >= 1
