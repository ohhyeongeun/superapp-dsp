# ADR-002: Hot-Key Data Skew 대응을 위한 2단계 Salted Aggregation 도입

- **Status**: Accepted
- **Context**: 특정 인기 가맹점·바이럴 커머스 상품·이벤트 계좌에 전체 트래픽의 80% 이상이 집중될 경우, 단순 `hash(entity_id) % N` 파티셔닝은 단일 워커에 OOM과 백프레셔를 유발합니다. 파티션 수만 늘려서는 단일 Hot Key가 여전히 1개 파티션에 몰리므로 근본 해결이 되지 않습니다.
- **Decision**: Hot-Key 임계치(`hot_key_threshold_rps`) 초과 시 `(base_part + salt) % N`으로 키를 충돌 없이 동적 분산해 **1단계 로컬 부분 집계(PartialAggregate)** 후 **2단계 글로벌 병합(Merge)** 을 수행합니다.
- **Trade-offs (포기한 것)**:
  - 2단계 셔플(Shuffle) 단계가 추가되어 정상 트래픽 대비 소량의 직렬화/네트워크 오버헤드가 발생합니다.
  - 이를 최소화하기 위해 모든 키가 아닌 **임계치를 초과한 Hot Key에만 동적 Salting**을 적용했습니다.
