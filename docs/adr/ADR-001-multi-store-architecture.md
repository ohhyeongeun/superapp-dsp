# ADR-001: Multi-Store Feature Serving Architecture (Online KV + OLAP)

- **Status**: Accepted
- **Context**: 슈퍼앱 내 추천·광고·FDS 서비스는 15ms 이내의 단건/배치 실시간 조회(Online Serving)를 요구하는 반면, 데이터 분석·코호트 집계·ML 학습 데이터 추출은 수억 건 규모의 컬럼형 스캔(OLAP)을 요구합니다.
- **Decision**: 단일 스토리지로 두 워크로드를 처리하지 않고, 스트리밍 엔진에서 **Online Store(Redis 계열 KV)** 와 **OLAP Store(ClickHouse 계열 컬럼형 DB)** 로 Dual-Write 분리합니다.
- **Trade-offs (포기한 것)**:
  - Online과 OLAP 간 **강한 일관성(Strong Consistency)** 대신 **최종 일관성(Eventual Consistency)** 을 수용했습니다.
  - 동일 데이터의 이중 저장으로 스토리지 비용이 소폭 증가하지만, OLAP의 대용량 스캔이 실시간 서빙 p99 지연시간을 침범하는 장애 전파를 원천 차단했습니다.
