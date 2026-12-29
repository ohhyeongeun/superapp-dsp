from __future__ import annotations

import time
from typing import Any

from fastapi import FastAPI, HTTPException, Response

from dsp.config import PlatformConfig
from dsp.governance.privacy import PrivacyGuard
from dsp.governance.rbac import AccessDeniedError, RBACAuthorizer
from dsp.models import (
    BatchFeatureRequest,
    OnlineFeatureRequest,
    OnlineFeatureResponse,
    UserEvent,
)
from dsp.observability.metrics import MetricsRegistry
from dsp.registry.loader import FeatureRegistry
from dsp.reverse_etl.sync_engine import ReverseETLEngine
from dsp.serving.resilience import CircuitBreaker, CircuitBreakerOpenError, SingleflightGroup
from dsp.stores.olap_store import SqliteOlapStore
from dsp.stores.online_store import InMemoryOnlineStore, OnlineStore, RedisOnlineStore
from dsp.streaming.engine import PartitionedStreamEngine


class DSPPlatformRuntime:
    """Wires Registry, Governance, Streaming, Multi-Store, Serving Resilience, and Reverse ETL."""

    def __init__(self, config: PlatformConfig | None = None) -> None:
        self.config = config or PlatformConfig()
        self.registry = FeatureRegistry.from_directory(self.config.registry_dir)
        self.privacy = PrivacyGuard(self.config.pii_hmac_secret)
        self.rbac = RBACAuthorizer()
        self.metrics = MetricsRegistry()

        if self.config.online_store_backend == "redis":
            self.online_store: OnlineStore = RedisOnlineStore(self.config.redis_url)
        else:
            self.online_store = InMemoryOnlineStore()

        self.olap_store = SqliteOlapStore(self.config.olap_sqlite_path)
        self.stream_engine = PartitionedStreamEngine(
            registry=self.registry,
            privacy=self.privacy,
            online_store=self.online_store,
            olap_store=self.olap_store,
            metrics=self.metrics,
            max_buffer_size=self.config.max_buffer_size,
        )
        self.reverse_etl = ReverseETLEngine(online_store=self.online_store, metrics=self.metrics)
        self.singleflight = SingleflightGroup()
        self.circuit_breakers: dict[str, CircuitBreaker] = {
            spec.name: CircuitBreaker(
                failure_threshold=self.config.circuit_breaker_failure_threshold,
                recovery_seconds=self.config.circuit_breaker_recovery_seconds,
            )
            for spec in self.registry.list_specs()
        }

    def fetch_online_features(self, req: OnlineFeatureRequest) -> OnlineFeatureResponse:
        start = time.perf_counter()
        entity_pseudo = self.privacy.pseudonymize(req.entity_id)
        merged_features: dict[str, Any] = {}
        degraded: list[str] = []

        for fg_name in req.feature_groups:
            try:
                spec = self.registry.get(fg_name)
            except KeyError as exc:
                raise HTTPException(status_code=404, detail=str(exc)) from exc

            try:
                self.rbac.authorize_read(req.caller_service, spec)
            except AccessDeniedError as exc:
                self.metrics.inc("dsp_serving_rbac_denied_total", caller=req.caller_service, feature_group=fg_name)
                raise HTTPException(status_code=403, detail=str(exc)) from exc

            cb = self.circuit_breakers[fg_name]
            sf_key = f"{fg_name}:{entity_pseudo}"

            try:
                values = self.singleflight.do(
                    sf_key,
                    lambda fg=fg_name, ek=entity_pseudo, breaker=cb: breaker.call(
                        lambda: self.online_store.get_features(fg, ek)
                    ),
                )
                if values:
                    merged_features.update(values)
            except (CircuitBreakerOpenError, Exception):
                degraded.append(fg_name)
                self.metrics.inc("dsp_serving_degraded_total", feature_group=fg_name)
                for rule in spec.aggregations:
                    if rule.feature_name in req.fallback_defaults:
                        merged_features[rule.feature_name] = req.fallback_defaults[rule.feature_name]
                    else:
                        merged_features[rule.feature_name] = 0

        elapsed_ms = round((time.perf_counter() - start) * 1000.0, 3)
        self.metrics.observe("dsp_serving_latency_ms", elapsed_ms, caller=req.caller_service)
        self.metrics.inc("dsp_serving_requests_total", caller=req.caller_service)

        if not degraded:
            served_from = "online_store"
        elif len(degraded) == len(req.feature_groups):
            served_from = "fallback"
        else:
            served_from = "partial_fallback"

        return OnlineFeatureResponse(
            entity_key_pseudonym=entity_pseudo,
            features=merged_features,
            degraded_groups=degraded,
            served_from=served_from,
            latency_ms=elapsed_ms,
        )


def create_app(runtime: DSPPlatformRuntime | None = None) -> FastAPI:
    rt = runtime or DSPPlatformRuntime()
    app = FastAPI(
        title="Super-App Data Service Platform (DSP)",
        version="0.1.0",
        description="Unified Real-Time Feature Store, Skew-Aware Streaming, Fault-Isolated Serving & Reverse ETL",
    )
    app.state.runtime = rt

    @app.get("/healthz")
    def healthz() -> dict[str, Any]:
        return {
            "status": "ok",
            "registered_feature_groups": len(rt.registry.list_specs()),
            "buffer_size": rt.stream_engine.buffer.size,
            "partition_skew_ratio": rt.stream_engine.partition_skew_ratio(),
        }

    @app.get("/v1/registry")
    def list_registry() -> list[dict[str, Any]]:
        return [spec.model_dump() for spec in rt.registry.list_specs()]

    @app.post("/v1/events/ingest")
    def ingest_events(events: list[UserEvent]) -> dict[str, Any]:
        accepted = sum(1 for ev in events if rt.stream_engine.ingest(ev))
        stats = rt.stream_engine.process_batch(batch_size=len(events))
        return {
            "accepted": accepted,
            "shed_to_dlq": len(events) - accepted,
            **stats,
        }

    @app.post("/v1/features/online", response_model=OnlineFeatureResponse)
    def get_online_features(req: OnlineFeatureRequest) -> OnlineFeatureResponse:
        return rt.fetch_online_features(req)

    @app.post("/v1/features/batch")
    def get_batch_features(req: BatchFeatureRequest) -> dict[str, Any]:
        results = [
            rt.fetch_online_features(
                OnlineFeatureRequest(
                    entity_id=eid,
                    feature_groups=req.feature_groups,
                    caller_service=req.caller_service,
                )
            ).model_dump()
            for eid in req.entity_ids
        ]
        return {"count": len(results), "results": results}

    @app.get("/v1/olap/rollup")
    def olap_rollup(domain: str | None = None) -> dict[str, Any]:
        return {"rows": rt.olap_store.query_domain_rollup(domain=domain)}

    @app.post("/v1/reverse-etl/trigger/{feature_group}")
    def trigger_reverse_etl(feature_group: str) -> dict[str, Any]:
        try:
            spec = rt.registry.get(feature_group)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        if not spec.reverse_etl.enabled:
            raise HTTPException(status_code=400, detail=f"Reverse ETL disabled for '{feature_group}'")
        result = rt.reverse_etl.sync_feature_group(spec)
        return {
            "feature_group": result.feature_group,
            "destination": result.destination,
            "synced_count": result.synced_count,
            "skipped_idempotent": result.skipped_idempotent,
            "dlq_count": result.dlq_count,
        }

    @app.get("/metrics")
    def metrics() -> Response:
        return Response(content=rt.metrics.render_prometheus(), media_type="text/plain; version=0.0.4")

    return app


app = create_app()
