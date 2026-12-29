from __future__ import annotations

from datetime import datetime, timezone
from enum import Enum
from typing import Any, Literal
from pydantic import BaseModel, Field


class Domain(str, Enum):
    FINANCE = "finance"
    PAYMENT = "payment"
    COMMERCE = "commerce"


class AggType(str, Enum):
    COUNT = "count"
    SUM = "sum"
    MAX = "max"
    AVG = "avg"


class UserEvent(BaseModel):
    event_id: str = Field(..., min_length=1)
    domain: Domain
    event_type: str = Field(..., min_length=1)
    user_id: str = Field(..., min_length=1)
    event_time: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    payload: dict[str, Any] = Field(default_factory=dict)


class AggregationRule(BaseModel):
    feature_name: str = Field(..., pattern=r"^[a-z][a-z0-9_]{2,63}$")
    field: str
    agg: AggType
    window_seconds: int = Field(..., ge=10, le=2592000)


class SkewMitigationConfig(BaseModel):
    enabled: bool = True
    salt_buckets: int = Field(default=8, ge=1, le=128)
    hot_key_threshold_rps: int = Field(default=50, ge=1)


class OnlineStorageConfig(BaseModel):
    enabled: bool = True
    ttl_seconds: int = Field(default=86400, ge=60)
    slo_p99_ms: int = Field(default=15, ge=1)


class OlapStorageConfig(BaseModel):
    enabled: bool = True
    retention_days: int = Field(default=365, ge=1)
    partition_by: str = "event_date"


class StorageConfig(BaseModel):
    online: OnlineStorageConfig = Field(default_factory=OnlineStorageConfig)
    olap: OlapStorageConfig = Field(default_factory=OlapStorageConfig)


class AccessControlConfig(BaseModel):
    allowed_readers: list[str] = Field(default_factory=list)
    require_pseudonymized_key: bool = True


class ReverseETLConfig(BaseModel):
    enabled: bool = False
    destination: str | None = None
    trigger_expression: str | None = None
    batch_size: int = Field(default=100, ge=1, le=10000)
    max_retries: int = Field(default=3, ge=0, le=10)


class FeatureGroupSpec(BaseModel):
    name: str = Field(..., pattern=r"^[a-z][a-z0-9_]{2,63}$")
    domain: Domain
    owner: str
    description: str
    entity_key: str = "user_id"
    pii_fields: list[str] = Field(default_factory=list)
    source_topic: str
    event_types: list[str] = Field(..., min_length=1)
    aggregations: list[AggregationRule] = Field(..., min_length=1)
    skew_mitigation: SkewMitigationConfig = Field(default_factory=SkewMitigationConfig)
    storage: StorageConfig = Field(default_factory=StorageConfig)
    access_control: AccessControlConfig = Field(default_factory=AccessControlConfig)
    reverse_etl: ReverseETLConfig = Field(default_factory=ReverseETLConfig)


class OnlineFeatureRequest(BaseModel):
    entity_id: str
    feature_groups: list[str] = Field(..., min_length=1)
    caller_service: str = Field(..., min_length=1)
    fallback_defaults: dict[str, Any] = Field(default_factory=dict)


class BatchFeatureRequest(BaseModel):
    entity_ids: list[str] = Field(..., min_length=1, max_length=500)
    feature_groups: list[str] = Field(..., min_length=1)
    caller_service: str = Field(..., min_length=1)


class OnlineFeatureResponse(BaseModel):
    entity_key_pseudonym: str
    features: dict[str, Any]
    degraded_groups: list[str] = Field(default_factory=list)
    served_from: Literal["online_store", "fallback", "partial_fallback"]
    latency_ms: float
