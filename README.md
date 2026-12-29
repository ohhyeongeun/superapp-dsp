# Super-App DSP (Data Service Platform)

금융·결제·커머스 등 여러 도메인에 흩어진 사용자 이벤트와 맥락을 실시간으로 수집·가공해 **재사용 가능한 피처(Feature)** 로 만들고, 추천·광고·FDS·실시간 타겟팅 서비스가 지연시간·정합성·비용 요구에 맞게 바로 꺼내 쓸 수 있도록 설계한 **통합 실시간 데이터 서비스 플랫폼(Feature Store + Skew-Aware Streaming + Unified Serving + Reverse ETL)** 레퍼런스 구현체입니다.

---

## 1. 해결하려는 문제와 설계 원칙 (Why & Trade-offs)

슈퍼앱 환경에서 도메인 팀이 각자 적재·집계·서빙 파이프라인을 개별 구축하면 다음 4가지 구조적 병목이 발생합니다.

1. **도메인 간 피처 단절**: 금융(송금)·결제·커머스 이벤트가 흩어져 있어 동일 사용자의 실시간 맥락을 재사용하기 어렵습니다.
2. **Hot-Key Skew & 백프레셔 장애**: 프로모션·인기 가맹점 등 특정 키에 트래픽이 집중되면 단일 파티션에 부하가 몰려 OOM과 연쇄 지연이 발생합니다.
3. **워크로드 충돌**: 추천/광고의 저지연 단건 조회(Online)와 분석/학습용 대량 스캔(OLAP)이 동일 저장소를 경합합니다.
4. **반복 운영 부담**: 신규 피처가 필요할 때마다 플랫폼 팀이 수동으로 파이프라인을 작성·배포해야 합니다.

### 핵심 아키텍처 트레이드오프 (상세 내용은 `docs/adr/` 참조)

| 설계 결정 | 선택한 구조 | 의도적으로 포기한 것 (Trade-off) |
| :--- | :--- | :--- |
| **Multi-Store 분리** (`ADR-001`) | 스트리밍 계층에서 Online KV(Redis) + OLAP(ClickHouse)로 Dual-Write | Online↔OLAP 간 강한 일관성(Strong Consistency)을 포기하고 최종 일관성(Eventual Consistency) 수용. 대신 분석 스캔의 실시간 서빙 p99 침범을 원천 차단 |
| **동적 2단계 Salting** (`ADR-002`) | Hot-Key 임계치 초과 시 `(base_part + salt) % N` 충돌 없는 분산 후 2단계 Merge | 셔플 단계 추가로 미세한 직렬화 비용 증가. 대신 모든 키가 아닌 Hot-Key에만 동적 적용해 오버헤드 최소화 |
| **선언형 YAML 셀프서브** (`ADR-003`) | 도메인 팀이 `registry/features/*.yaml` PR로 피처·SLO·RBAC·Reverse ETL 선언 | 임의 커스텀 UDF 자유도를 일부 포기하고 표준 집계(`count/sum/max/avg`)로 제약해 플랫폼 거버넌스·안정성 확보 |

---

## 2. 아키텍처 개요

```mermaid
flowchart LR
    A["Multi-Domain Events<br/>(Finance / Payment / Commerce)"] --> B["Bounded Backpressure Buffer<br/>+ PII Pseudonymization (HMAC)"]
    B -->|Overflow / Invalid| DLQ["Dead Letter Queue (DLQ)"]
    B --> C["Partitioned Stream Engine<br/>(Two-Phase Salted Aggregation)"]
    R["Self-Serve YAML Registry<br/>(registry/features/*.yaml)"] -.-> C
    R -.-> S
    C --> O["Online Feature Store<br/>(Redis / In-Memory TTL)"]
    C --> L["OLAP Store<br/>(ClickHouse / SQLite Rollup)"]
    O --> S["Unified Serving API (FastAPI)<br/>RBAC · Singleflight · Circuit Breaker"]
    O --> E["Reverse ETL Engine<br/>Idempotency · Backoff · DLQ"]
    S --> M["Prometheus /metrics & Alerts"]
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

## 4. 주요 구성 요소

- **Self-Serve Feature Registry (`registry/features/*.yaml`, `src/dsp/registry/`)**: 도메인별 피처·윈도우·PII 필드·RBAC 허용 서비스·Reverse ETL 트리거를 선언하고 `dsp-cli validate` / `dsp-cli plan`으로 CI 자동 검증.
- **Privacy & Access Control (`src/dsp/governance/`)**: HMAC-SHA256 기반 결정적 가명처리(도메인 간 조인 가능, 원본 식별자 미저장), 필드 마스킹, 도메인 스코프 RBAC.
- **Skew-Aware Streaming & Backpressure (`src/dsp/streaming/`, `pipelines/flink_feature_job.py`)**: 2단계 Salted Aggregation, 슬라이딩 윈도우 만료 처리, High Watermark 기반 백프레셔 DLQ 격리, 프로덕션 PyFlink/Flink SQL 레퍼런스 잡.
- **Unified Serving Backend (`src/dsp/serving/`)**: FastAPI 기반 `/v1/events/ingest`, `/v1/features/online`, `/v1/features/batch`, `/v1/olap/rollup`, `/v1/reverse-etl/trigger/{fg}`, `/metrics`(Prometheus). Per-Feature-Group Circuit Breaker 및 Singleflight 내장.
- **Reverse ETL (`src/dsp/reverse_etl/`)**: 조건식 기반 타겟팅 세그먼트 추출, Idempotency Key 중복 전송 방지, 지수 백오프 재시도 및 DLQ.
- **Observability & Operations (`infra/`, `docs/runbooks/`)**: Docker Compose(Redpanda·Redis·ClickHouse·Prometheus), SLO/Skew/Circuit Breaker 알람 룰(`alerts.yml`), 장애 대응 런북.

---

## 5. 빠른 시작 (Quickstart)

```bash
# 1. 의존성 설치
pip install -r requirements.txt
pip install -e .

# 2. 셀프서브 YAML 레지스트리 검증 & 실행 계획 확인
dsp-cli validate --registry-dir registry/features
dsp-cli plan --registry-dir registry/features

# 3. 전체 테스트 실행 (10개 통합/단위 테스트)
pytest -v

# 4. Skew 완화 & 서빙 장애 격리 벤치마크 실행
PYTHONPATH=src python benchmarks/run_benchmarks.py

# 5. 로컬 API 서버 실행 (Swagger UI: http://localhost:8000/docs)
PYTHONPATH=src uvicorn dsp.serving.app:app --reload
```

프로덕션 스택(Redpanda + Redis + ClickHouse + Prometheus + DSP API) 실행:
```bash
docker compose -f infra/docker-compose.yml up --build
```
