# ADR-003: 도메인 자율 운영을 위한 선언형 YAML Feature Registry (Self-Serve)

- **Status**: Accepted
- **Context**: 금융·결제·커머스 등 각 도메인 팀이 개별적으로 적재·집계·서빙 파이프라인을 구축하면서 중복 운영 비용과 스키마 불일치가 누적되었습니다.
- **Decision**: 도메인 엔지니어가 `registry/features/*.yaml`에 소스 토픽, 집계 윈도우, PII 필드, 접근제어(RBAC), Reverse ETL 조건을 선언하고 Git PR을 올리면 CI(`dsp-cli validate`)가 자동 검증 후 플랫폼에 반영하는 셀프서브 구조를 채택했습니다.
- **Trade-offs (포기한 것)**:
  - 임의의 복잡한 커스텀 UDF(Arbitrary Code Execution)를 YAML만으로 자유롭게 작성하는 유연성은 일부 포기하고, 표준화된 집계 연산(`count`, `sum`, `max`, `avg`)과 안전하게 샌드박싱된 트리거 표현식으로 제약해 플랫폼 안정성과 거버넌스를 우선했습니다.
