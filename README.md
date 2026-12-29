# Super-App DSP (Data Service Platform)

![Python 3.11+](https://img.shields.io/badge/Python-3.11%2B-3776AB?logo=python&logoColor=white)
![Go 1.22](https://img.shields.io/badge/Go-1.22-00ADD8?logo=go&logoColor=white)
![FastAPI](https://img.shields.io/badge/Control%20Plane-FastAPI-009688?logo=fastapi&logoColor=white)
![Flink SQL](https://img.shields.io/badge/Streaming-Flink%20SQL-E6526F)
![Prometheus](https://img.shields.io/badge/Observability-Prometheus-E6522C?logo=prometheus&logoColor=white)

금융·결제·커머스 등 여러 도메인에 흩어진 사용자 이벤트와 맥락을 실시간으로 수집·가공해 **재사용 가능한 피처(Feature)** 로 만들고, 추천·광고·FDS·실시간 타겟팅 서비스가 지연시간·정합성·비용 요구에 맞게 바로 꺼내 쓸 수 있도록 설계한 **통합 실시간 데이터 서비스 플랫폼(Feature Store + Skew-Aware Streaming + Polyglot Serving + Reverse ETL)** 입니다.

---

## 1. 해결하려는 문제와 설계 원칙 (Why & Trade-offs)

슈퍼앱 환경에서 도메인 팀이 각자 적재·집계·서빙 파이프라인을 개별 구축하면 4가지 구조적 병목이 발생합니다.

1. **도메인 간 피처 단절**: 금융(송금)·결제·커머스 이벤트가 흩어져 있어 동일 사용자의 실시간 맥락을 재사용하기 어렵습니다.
2. **Hot-Key Skew & 백프레셔 장애**: 프로모션·인기 가맹점 등 특정 키에 트래픽이 집중되면 단일 파티션에 부하가 몰려 OOM과 연쇄 지연이 발생합니다.
3. **워크로드 충돌**: 추천/광고의 저지연 단건 조회(Online)와 분석/학습용 대량 스캔(OLAP)이 동일 저장소를 경합합니다.
4. **반복 운영 부담**: 신규 피처가 필요할 때마다 플랫폼 팀이 수동으로 파이프라인을 작성·배포해야 합니다.

### 핵심 아키텍처 의사결정 및 포기한 것 (`docs/adr/`)

| ADR | 선택한 구조 | 의도적으로 포기한 것 (Trade-off) |
| :--- | :--- | :--- |
| **[ADR-001](docs/adr/ADR-001-multi-store-architecture.md)** Multi-Store 분리 | 스트리밍 계층에서 Online KV(Redis) + OLAP(ClickHouse)로 Dual-Write | Online↔OLAP 간 강한 일관성(Strong Consistency)을 포기하고 최종 일관성(Eventual Consistency) 수용. 대신 분석 스캔의 실시간 서빙 p99 침범을 원천 차단 |
| **[ADR-002](docs/adr/ADR-002-salted-aggregation-skew-mitigation.md)** 동적 2단계 Salting | Hot-Key 임계치 초과 시 `(base_part + salt) % N` 충돌 없는 분산 후 2단계 Merge | 셔플 단계 추가로 미세한 직렬화 비용 증가. 모든 키가 아닌 Hot-Key에만 동적 적용해 정상 트래픽 오버헤드 최소화 |
| **[ADR-003](docs/adr/ADR-003-self-serve-declarative-registry.md)** 선언형 YAML 셀프서브 | 도메인 팀이 `registry/features/*.yaml` PR로 피처·SLO·RBAC·Reverse ETL 선언 | 임의 커스텀 UDF 자유도를 일부 포기하고 표준 집계(`count/sum/max/avg`)로 제약해 플랫폼 거버넌스·안정성 확보 |
| **[ADR-004](docs/adr/ADR-004-polyglot-go-serving-dataplane.md)** Polyglot Serving 분리 | Python Control Plane(레지스트리·파이프라인·Reverse ETL) + Go 1.22 Data Plane(고처리량 서빙) | 단일 언어 유지보수 단순성을 포기하는 대신, API 스펙과 HMAC 가명 키 규약을 표준화해 서빙 계층만 독립 수평 확장 가능하도록 분리 |

---

## 2. 아키텍처 개요

```mermaid
flowchart LR
    A["Multi-Domain Events<br/>(Finance / Payment / Commerce)"] --> B["Bounded Backpressure Buffer<br/>+ PII Pseudonymization (HMAC)"]
    B -->|Overflow / Invalid| DLQ["Dead Letter Queue (DLQ)"]
    B --> C["Partitioned Stream Engine<br/>(Two-Phase Salted Aggregation)"]
    R["Self-Serve YAML Registry<br/>(registry/features/*.yaml)"] -.-> C
    R -.-> S1
    R -.-> S2
    C --> O["Online Feature Store<br/>(Redis / In-Memory TTL)"]
    C --> L["OLAP Store<br/>(ClickHouse / SQLite Rollup)"]
    O --> S1["Control Plane API (Python/FastAPI :8000)<br/>Ingest · Registry · OLAP · Reverse ETL"]
    O --> S2["High-Throughput Data Plane (Go 1.22 :8080)<br/>RBAC · Rate Limiter · Singleflight · Circuit Breaker"]
    O --> E["Reverse ETL Engine<br/>Idempotency · Backoff · DLQ"]
    S1 --> M["Prometheus /metrics & Alerts"]
    S2 --> M
```

---

## 3. 실측 벤치마크 결과 (`benchmarks/run_benchmarks.py`)

`PYTHONPATH=src python3 benchmarks/run_benchmarks.py` 실행 기준(단일 노드 로컬 시뮬레이션, 8개 파티션, 20,000건 중 85% 단일 Hot-Key 집중 시나리오):

### 3-1. Hot-Key Data Skew 완화 (20,000 events, 85% Hot-Key, 8 Partitions)

| 방식 | 처리 시간 | 처리량 (events/sec) | 최대 파티션 부하 | 최소 파티션 부하 | Skew Ratio (Max/Avg) |
| :--- | ---: | ---: | ---: | ---: | ---: |
| Naive Hashing | 403.67 ms | 49,545.4 | 17,240 | 240 | **6.896x** |
| **Two-Phase Salted Aggregation** | **331.76 ms** | **60,284.5** | **3,460** | **1,650** | **1.384x (-79.9% 최대 부하 감소)** |

### 3-2. 서빙 백엔드 지연시간 및 장애 격리 (Singleflight & Circuit Breaker)

| 시나리오 | 측정 지표 | 결과 |
| :--- | :--- | :--- |
| 정상 상태 Online 조회 (2,000 reqs) | p50 / p95 / p99 | **0.009 ms / 0.012 ms / 0.019 ms** |
| Hot-Key 동시 폭주 (64 concurrent, 15ms Store 지연 시뮬레이션) | Singleflight 병합률 / 전체 소요 시간 | **62 / 64건 병합**, 총 **34.22 ms** |
| Online Store 전면 장애 시 Circuit Breaker Open (500 reqs) | Fail-Fast Fallback p50 / p99 | **0.011 ms / 0.091 ms** (연쇄 타임아웃 차단) |

---

## 4. 프로젝트 구조

```text
superapp-dsp/
├── registry/features/                 # 도메인별 선언형 YAML Feature Spec (금융·결제·커머스)
├── src/dsp/                           # Python Control Plane & Streaming Engine
│   ├── governance/                    # HMAC-SHA256 결정적 가명처리, 필드 마스킹, 도메인 RBAC
│   ├── registry/                      # YAML 스키마·중복·SLO 검증 로더
│   ├── streaming/                     # 2단계 Salted Aggregation, 슬라이딩 윈도우, 백프레셔 DLQ
│   ├── stores/                        # Online Store (Redis/Memory) & OLAP Store (ClickHouse/SQLite)
│   ├── serving/                       # FastAPI 통합 API, Circuit Breaker, Singleflight
│   ├── reverse_etl/                   # Idempotency Key·지수 백오프·DLQ 기반 Reverse ETL
│   └── cli.py                         # 셀프서브 CLI (`dsp-cli validate`, `dsp-cli plan`)
├── services/serving-go/               # Go 1.22 고처리량 Online Serving Data Plane (Zero External Deps)
│   ├── cmd/dsp-serving/               # Graceful shutdown HTTP 서버 (:8080)
│   └── internal/
│       ├── privacy/                   # Python과 동일한 HMAC-SHA256 가명 키 생성
│       ├── resilience/                # Circuit Breaker, Singleflight, Per-Caller Rate Limiter
│       ├── store/                     # TTL Online Store + 장애/지연 주입 훅
│       └── server/                    # `/v1/features/online`, `/v1/features/batch`, `/metrics` + Go 테스트/벤치마크
├── pipelines/flink_feature_job.py     # 프로덕션 PyFlink / Flink SQL 2단계 Salted 집계 레퍼런스
├── benchmarks/run_benchmarks.py       # 재현 가능한 Skew 완화 및 장애 격리 벤치마크
├── infra/                             # Docker Compose(Redpanda·Redis·ClickHouse·Prometheus), 알람 룰, CI 템플릿
├── docs/adr/                          # 아키텍처 의사결정 기록 (ADR-001 ~ ADR-004)
├── docs/runbooks/                     # Hot-Key Skew 및 Online Store 장애 대응 런북
└── tests/                             # Python 단위·통합 테스트 10종
```

---

## 5. 빠른 시작 (Quickstart)

### Python Control Plane & Streaming / Benchmarks
```bash
pip install -r requirements.txt
pip install -e .

# 1. 셀프서브 YAML 레지스트리 검증 및 실행 계획 확인
dsp-cli validate --registry-dir registry/features
dsp-cli plan --registry-dir registry/features

# 2. 단위·통합 테스트 및 실측 벤치마크 실행
pytest -v
PYTHONPATH=src python benchmarks/run_benchmarks.py

# 3. Control Plane API 서버 실행 (Swagger UI: http://localhost:8000/docs)
PYTHONPATH=src uvicorn dsp.serving.app:app --reload
```

### Go 1.22 High-Throughput Serving Data Plane
```bash
cd services/serving-go

# 1. Race Detector 포함 전체 테스트 및 마이크로 벤치마크 실행
go test -v -race ./...
go test -bench=. -benchmem ./internal/server

# 2. Go 서빙 서버 실행 (:8080)
go run ./cmd/dsp-serving
```

### 전체 스택 실행 (Docker Compose)
```bash
docker compose -f infra/docker-compose.yml up --build
```

---

## 6. 주요 API 예시

```bash
# 1. 멀티 도메인 이벤트 수집 (커머스 장바구니 이벤트 -> Online + OLAP 동시 적재)
curl -X POST http://localhost:8000/v1/events/ingest \
  -H "Content-Type: application/json" \
  -d '[{"event_id":"ev_1","domain":"commerce","event_type":"cart_added","user_id":"user_777","payload":{"price":55000}}]'

# 2. 실시간 Online 피처 조회 (RBAC 검증 + Singleflight + Circuit Breaker)
curl -X POST http://localhost:8000/v1/features/online \
  -H "Content-Type: application/json" \
  -d '{"entity_id":"user_777","feature_groups":["commerce_live_intent"],"caller_service":"ads-targeting-service"}'

# 3. Reverse ETL 트리거 (조건 충족 세그먼트를 타겟팅 API로 멱등 전송)
curl -X POST http://localhost:8000/v1/reverse-etl/trigger/commerce_live_intent

# 4. Prometheus 메트릭 확인
curl http://localhost:8000/metrics
curl http://localhost:8080/metrics
```

---

## 7. 운영 문서 및 장애 대응

- **아키텍처 결정 기록**: [ADR-001](docs/adr/ADR-001-multi-store-architecture.md) · [ADR-002](docs/adr/ADR-002-salted-aggregation-skew-mitigation.md) · [ADR-003](docs/adr/ADR-003-self-serve-declarative-registry.md) · [ADR-004](docs/adr/ADR-004-polyglot-go-serving-dataplane.md)
- **장애 대응 런북**: [Hot-Key Skew 및 Online Store 지연 장애 런북](docs/runbooks/hot-key-incident-postmortem.md)
- **CI 활성화**: `infra/ci/github-actions-ci.yml`을 `.github/workflows/ci.yml`로 이동하면 Python(레지스트리 검증·pytest·벤치마크)과 Go(`go test -race`·벤치마크) CI가 자동 실행됩니다.
