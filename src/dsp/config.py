from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class PlatformConfig:
    registry_dir: Path = Path(
        os.getenv("DSP_REGISTRY_DIR", Path(__file__).resolve().parents[2] / "registry" / "features")
    )
    pii_hmac_secret: str = os.getenv("DSP_PII_HMAC_SECRET", "dev-only-rotate-in-kms-2026")
    online_store_backend: str = os.getenv("DSP_ONLINE_STORE", "memory")  # memory | redis
    redis_url: str = os.getenv("DSP_REDIS_URL", "redis://localhost:6379/0")
    olap_store_backend: str = os.getenv("DSP_OLAP_STORE", "sqlite")  # sqlite | clickhouse
    olap_sqlite_path: str = os.getenv("DSP_OLAP_SQLITE_PATH", ":memory:")
    max_buffer_size: int = int(os.getenv("DSP_MAX_BUFFER_SIZE", "10000"))
    default_serving_timeout_ms: int = int(os.getenv("DSP_SERVING_TIMEOUT_MS", "25"))
    circuit_breaker_failure_threshold: int = int(os.getenv("DSP_CB_FAILURE_THRESHOLD", "5"))
    circuit_breaker_recovery_seconds: float = float(os.getenv("DSP_CB_RECOVERY_SECONDS", "15.0"))
