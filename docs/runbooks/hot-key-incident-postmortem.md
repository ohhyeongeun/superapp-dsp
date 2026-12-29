# Incident Runbook & Postmortem: Hot-Key Skew 및 Online Store 지연 장애 대응

## 1. 장애 탐지 시그널 (Prometheus Alerts)
- `DSPPartitionHotKeySkewDetected`: `dsp_stream_partition_skew_ratio > 2.5` (1분 이상 지속)
- `DSPServingLatencySLOBreach`: `dsp_serving_latency_ms_p99 > 15ms` (2분 이상 지속)
- `DSPCircuitBreakerDegradedSpike`: 5분 내 Fallback 전환 50건 초과

## 2. 즉시 완화 조치 (Mitigation)
1. **스트리밍 계층**: 대상 Feature Group YAML의 `skew_mitigation.salt_buckets`를 2배로 상향(예: 8 -> 16)하고 `hot_key_threshold_rps`를 하향 조정.
2. **서빙 계층**: `SingleflightGroup` 요청 병합 비율(`coalesced_count`) 및 Circuit Breaker 상태 확인. Online Store 장애 시 Circuit Breaker가 자동 Open되어 `fallback_defaults`를 반환하므로 상위 추천/광고 서비스의 타임아웃 연쇄 장애를 차단함.
3. **백프레셔 보호**: `BoundedBackpressureBuffer`가 High Watermark(85%) 도달 시 초과 이벤트를 DLQ로 격리하여 워커 OOM을 방지. 장애 해소 후 DLQ 리플레이 수행.

## 3. 재발 방지 (Systemic Fix)
- 신규 이벤트/프로모션 전 도메인 팀이 `dsp-cli validate` 및 `benchmarks/run_benchmarks.py`로 예상 Hot-Key 부하를 사전 검증하도록 CI 게이트에 통합.
