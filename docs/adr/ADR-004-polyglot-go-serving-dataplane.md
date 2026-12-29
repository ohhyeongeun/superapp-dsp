# ADR-004: Polyglot Serving — Python Control Plane + Go High-Throughput Data Plane

- **Status**: Accepted
- **Context**: 피처 레지스트리 검증, 데이터 파이프라인 오케스트레이션, ML/OLAP 생태계 연동에는 Python 생산성이 뛰어나지만, 초당 수만 QPS의 온라인 피처 서빙(p99 < 10~15ms SLO)에서는 GIL 제약과 높은 메모리 오버헤드가 병목이 됩니다.
- **Decision**:
  - **Control Plane (`src/dsp/`)**: Python(FastAPI)으로 선언형 YAML 레지스트리, 스트리밍 시뮬레이터, Reverse ETL, OLAP 롤업을 담당.
  - **High-Throughput Data Plane (`services/serving-go/`)**: 외부 의존성이 없는 순수 Go 1.22(`net/http`, `sync`, `crypto/hmac`) 서빙 서버를 분리 구현해 Goroutine 기반 배치 Fan-out, Per-Caller Token Bucket Rate Limiter, Singleflight, Per-Feature-Group Circuit Breaker를 제공.
  - 두 런타임 모두 동일한 `HMAC-SHA256` 결정적 가명 키 포맷(`psd_<24-hex>`)과 JSON API 스펙(`/v1/features/online`, `/v1/features/batch`, `/metrics`)을 공유.
- **Trade-offs (포기한 것)**:
  - 단일 언어 코드베이스의 단순성을 포기하고 Python/Go 이중 언어 유지보수 비용을 감수했습니다.
  - 대신 API 계약과 가명 키 규약을 표준화해 서빙 트래픽 급증 시 Go Data Plane만 독립적으로 수평 확장(HPA)할 수 있는 구조를 확보했습니다.
