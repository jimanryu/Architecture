# Kafka 기반 데이터 파이프라인 구성 설계서

Dec 11, 2026 · @유지만

## 1. 개요

본 설계서는 온프레미스 Apache Kafka(KRaft 모드) 클러스터를 중심으로 수집 → 처리 → 적재 3계층 데이터 파이프라인을 구성하는 기준안이다. 운영 DB 변경분(CDC), 애플리케이션 이벤트, 장비·센서 로그를 하나의 이벤트 백본으로 모아 실시간 처리와 데이터레이크 적재를 동시에 지원한다.

### 1.1 목적

- 시스템 간 점대점(Point-to-Point) 연동을 Kafka 중심의 발행/구독 구조로 대체해 결합도를 낮춘다.
- 데이터 발생부터 분석 저장소 도착까지 지연을 수 초 이내로 줄인다.
- 스키마 관리와 재처리(replay)가 가능한 표준 수집 경로를 마련한다.

### 1.2 범위

| 구분 | 포함 | 제외 |
| --- | --- | --- |
| 수집 | Producer SDK 가이드, Kafka Connect(Source), Debezium CDC | 원천 시스템 자체 개선 |
| 처리 | Kafka Streams / Apache Flink 스트림 처리 | ML 모델 학습 파이프라인 |
| 적재 | Sink 커넥터, 오브젝트 스토리지(S3 호환), OLAP DB | BI 대시보드 구성 |
| 운영 | 모니터링, 보안, 백업·DR | 조직·인력 운영 체계 |

### 1.3 전제조건 (설계 가정)

아래 수치는 사이징을 위한 가정값이며, 실측 후 4장·5장의 산정식에 대입해 재계산한다.

- 유입량: 평균 50 MB/s, 피크 100 MB/s (압축 전)
- 메시지 크기: 평균 1 KB, 피크 초당 약 10만 건
- 보존 기간: 기본 7일, 원본 장기 보관은 데이터레이크에서 담당
- 배포 환경: 온프레미스 베어메탈 또는 VM, Kubernetes는 처리 계층에만 선택 적용

### 1.4 용어

| 용어 | 설명 |
| --- | --- |
| Broker | 메시지를 저장·전달하는 Kafka 서버 노드 |
| KRaft | ZooKeeper 없이 Kafka 자체 Raft 합의로 메타데이터를 관리하는 모드 (Kafka 4.x 기본) |
| Topic / Partition | 메시지의 논리 채널 / 병렬 처리와 순서 보장의 단위 |
| RF (Replication Factor) | 파티션 복제본 수 |
| ISR | 리더와 동기화된 복제본 집합 (In-Sync Replicas) |
| CDC | DB 변경 데이터를 로그 기반으로 추출하는 방식 (Change Data Capture) |
| DLQ | 처리 실패 메시지를 격리하는 토픽 (Dead Letter Queue) |

## 2. 요구사항

핵심 목표는 피크 100 MB/s 유입을 메시지 유실 없이 받고, 브로커 1대 장애 시에도 서비스 중단이 없는 것이다.

### 2.1 기능 요구사항

| ID | 요구사항 | 비고 |
| --- | --- | --- |
| F-01 | DB 변경분을 실시간 수집(CDC)한다 | Debezium, 초기 스냅샷 포함 |
| F-02 | 애플리케이션·장비 이벤트를 Producer API 또는 REST로 수집한다 | REST는 Kafka REST Proxy |
| F-03 | 파일·로그를 에이전트로 수집한다 | Fluent Bit / Vector → Kafka |
| F-04 | 스키마를 중앙 등록하고 호환성을 검사한다 | Schema Registry, BACKWARD 호환 |
| F-05 | 필터링·정제·조인·윈도 집계를 스트림으로 처리한다 | Flink 또는 Kafka Streams |
| F-06 | 처리 결과를 데이터레이크와 OLAP DB에 적재한다 | Iceberg 테이블 + ClickHouse 등 |
| F-07 | 특정 시점부터 재처리(replay)한다 | 보존 기간 내 오프셋 리셋 |
| F-08 | 처리 실패 메시지를 격리하고 재처리한다 | DLQ 토픽 |

### 2.2 비기능 요구사항

| 항목 | 목표 | 확인 방법 |
| --- | --- | --- |
| 처리량 | 유입 피크 100 MB/s, 확장 여유 2배 | 부하 테스트(kafka-producer-perf-test) |
| 지연 | 수집→Kafka p99 50 ms 이하, 수집→적재 p95 5초 이하 | 엔드투엔드 타임스탬프 비교 |
| 가용성 | 99.9% 이상, 브로커 1대 장애 시 무중단 | 장애 주입 테스트 |
| 내구성 | 확인(ack)된 메시지 유실 0건 | acks=all, min.insync.replicas=2 |
| 보존 | Kafka 7일, 데이터레이크 장기 | 토픽 설정·수명주기 정책 |
| 확장성 | 브로커 추가로 선형 확장 | 파티션 재배치 리허설 |
| 보안 | 전 구간 TLS, 인증·ACL 적용 | 보안 점검 |
| 운영성 | 지표·로그·알람 일원화 | 대시보드·알람 시나리오 검수 |

## 3. 전체 아키텍처

파이프라인은 원천 → 수집 → Kafka → 처리 → 적재의 단방향 흐름이며, 모든 데이터는 Kafka raw 토픽에 먼저 기록된 뒤 정제·가공 단계를 거친다.

&#91;embedded content: 데이터 파이프라인 전체 구성 · 수집·Kafka·처리·적재·DR\]

수집 경로는 모두 raw 토픽에 쓰고, 스트림 처리는 raw를 읽어 refined·curated 토픽에 다시 쓴다. Sink 커넥터가 각 저장소로 적재하고, MirrorMaker 2가 DR 사이트로 복제하며, Schema Registry는 수집과 처리 양쪽의 직렬화 스키마를 검증한다.

## 4. Kafka 클러스터 설계

운영 클러스터는 KRaft 컨트롤러 3대와 브로커 6대로 구성하고, 브로커는 3개 랙에 2대씩 분산한다. ZooKeeper는 Kafka 4.x에서 제거되었으므로 처음부터 KRaft로 구축한다.

### 4.1 노드 구성

| 역할 | 수량 | CPU | 메모리 | 디스크 | 네트워크 |
| --- | --- | --- | --- | --- | --- |
| 브로커 | 6 | 32 core | 128 GB (JVM 힙 6 GB, 나머지 페이지 캐시) | NVMe 3.84 TB × 8 (JBOD, 약 30 TB) | 25 GbE × 2 (본딩) |
| KRaft 컨트롤러 | 3 | 8 core | 32 GB | SSD 480 GB × 2 (RAID1) | 10 GbE × 2 |
| Schema Registry | 2 | 8 core | 16 GB | OS 디스크 | 10 GbE |
| Kafka Connect 워커 | 3 | 16 core | 64 GB | OS 디스크 | 10/25 GbE |

- 소프트웨어: Apache Kafka 4.x 최신 안정판, Java 17 이상, RHEL/Rocky 9 계열
- 컨트롤러는 브로커와 분리(dedicated)해 브로커 부하가 메타데이터 합의에 영향을 주지 않게 한다.
- 랙 정보(`broker.rack`)를 설정해 복제본이 서로 다른 랙에 놓이도록 한다.

### 4.2 스토리지 산정

압축 효과는 여유분으로 남기고 무압축 기준으로 보수적으로 산정한다.

```latex
\text{필요 용량} = \frac{\text{평균 유입} \times 86{,}400 \times \text{보존일} \times RF}{\text{목표 사용률}} = \frac{50\,\text{MB/s} \times 86{,}400 \times 7 \times 3}{0.6} \approx 151\,\text{TB}
```

- 일 유입량: 50 MB/s × 86,400초 ≈ 4.3 TB/일
- 7일 × RF 3 = 약 91 TB, 디스크 사용률 60% 상한 적용 시 약 151 TB
- 브로커당 약 25 TB 필요 → NVMe 8개 JBOD(약 30 TB) 구성
- zstd/lz4 압축(통상 2배 이상) 적용 시 실사용은 절반 이하로 예상

### 4.3 네트워크 산정

- 피크 기준 클러스터 유입 100 MB/s, 복제 트래픽 200 MB/s (RF 3)
- 컨슈머 그룹 3개 동시 소비 가정 시 송출 300 MB/s, DR 복제 100 MB/s 추가
- 브로커당 송출 약 100\~120 MB/s(약 1 Gbps) 수준으로 25 GbE 대비 여유가 크다. 브로커 1대 장애 후 재복제와 파티션 재배치 트래픽을 감안한 여유다.

### 4.4 주요 브로커 설정

| 설정 | 값 | 이유 |
| --- | --- | --- |
| `default.replication.factor` | 3 | 랙 3개에 1개씩 복제본 배치 |
| `min.insync.replicas` | 2 | 브로커 1대 장애에도 쓰기 가능, 유실 방지 |
| `unclean.leader.election.enable` | false | 동기화되지 않은 복제본의 리더 승격 금지 |
| `auto.create.topics.enable` | false | 토픽은 승인 절차로만 생성 |
| `log.retention.hours` | 168 | 기본 7일 보존 |
| `log.segment.bytes` | 1 GB | 세그먼트 크기 표준화 |
| `num.network.threads` / `num.io.threads` | 8 / 16 | 코어 수 기준 초기값, 부하 테스트로 조정 |
| `compression.type` | producer | 프로듀서 압축 유지 |
| `message.max.bytes` | 1 MB | 대용량 페이로드는 오브젝트 스토리지 참조로 전달 |

OS 튜닝: `vm.swappiness=1`, XFS 파일시스템, `noatime` 마운트, 파일 디스크립터 100,000 이상.

## 5. 토픽·파티션·스키마 설계

토픽은 계층(raw → refined → curated)과 도메인으로 이름을 정하고, 모든 메시지는 Schema Registry에 등록된 Avro 스키마로 직렬화한다.

### 5.1 토픽 명명 규칙

형식: `<계층>.<도메인>.<데이터셋>.<버전>`

| 계층 | 용도 | 예시 | 보존 |
| --- | --- | --- | --- |
| raw | 원천 그대로 수집 | `raw.order.orders-cdc.v1` | 7일 |
| refined | 정제·표준화·중복 제거 | `refined.order.orders.v1` | 7일 |
| curated | 조인·집계 등 업무 가공 | `curated.sales.daily-revenue.v1` | 3일 또는 compact |
| dlq | 처리 실패 격리 | `dlq.order.orders-cdc.v1` | 14일 |
| internal | 커넥터·스트림 내부 상태 | `_connect-offsets`, `app-id-*-changelog` | 시스템 관리 |

- 소문자, 하이픈 사용, 점은 구분자로만 사용한다.
- 호환이 깨지는 스키마 변경은 새 버전 토픽(`.v2`)으로 분리하고 일정 기간 병행 운영한다.
- 최신 상태만 필요한 마스터성 데이터는 `cleanup.policy=compact`를 적용한다.

### 5.2 파티션 수 산정

```latex
P = \max\left(\frac{T_{peak}}{T_{producer}},\ \frac{T_{peak}}{T_{consumer}}\right) \times \text{성장 계수}
```

- T\_peak: 토픽 피크 처리량, T\_producer / T\_consumer: 파티션 하나당 실측 처리량
- 예: 피크 30 MB/s, 컨슈머 1개당 5 MB/s, 성장 계수 2 → 30 / 5 × 2 = 12개
- 브로커 수(6)의 배수로 맞춰 리더를 고르게 분산한다(6, 12, 24 …).
- 파티션 수는 늘릴 수만 있고, 늘리면 키별 순서가 바뀌므로 초기에 여유 있게 잡는다.
- 클러스터 전체 파티션(복제본 포함)은 브로커당 4,000개 이하로 관리한다.

### 5.3 메시지 키와 순서 보장

- 순서가 필요한 단위(주문 ID, 장비 ID 등)를 메시지 키로 지정해 같은 파티션에 들어가게 한다.
- 특정 키에 트래픽이 몰리는 핫 파티션을 감시하고, 필요하면 키에 접미사를 붙여 분산한다.

### 5.4 스키마 관리

| 항목 | 기준 |
| --- | --- |
| 포맷 | Avro (외부 연동은 JSON Schema 허용) |
| 레지스트리 | Schema Registry 2대 이중화, 저장소는 Kafka `_schemas` 토픽 |
| 서브젝트 전략 | TopicNameStrategy (토픽당 1 스키마) |
| 호환성 | BACKWARD 기본, 컨슈머 먼저 배포 후 프로듀서 배포 |
| 필수 필드 | `event_id`, `event_time`, `source`, `schema_version` |
| 변경 절차 | 스키마 PR → CI 호환성 검사 → 레지스트리 등록 → 배포 |

### 5.5 토픽 생성·변경 절차

1. 신청서(토픽명, 처리량, 보존, 키, 소유 팀) 제출
2. 플랫폼 팀이 파티션 수·설정 검토
3. GitOps 저장소에 토픽 정의(YAML) 반영 후 자동 적용
4. ACL·쿼터 함께 부여

## 6. 수집 계층

수집은 원천 유형별로 세 가지 경로를 표준으로 하며, 모든 경로는 raw 계층 토픽에 도착한다.

| 원천 유형 | 수집 방식 | 도구 | 대상 토픽 |
| --- | --- | --- | --- |
| 운영 DB (MySQL, PostgreSQL, Oracle) | 로그 기반 CDC | Debezium Source Connector | `raw.<도메인>.<테이블>-cdc.v1` |
| 애플리케이션 이벤트 | Producer API 직접 발행 | Kafka 클라이언트 (Java/Python/Go) | `raw.<도메인>.<이벤트>.v1` |
| HTTP 발신만 가능한 시스템 | REST 호출 | Kafka REST Proxy | 동일 |
| 로그 파일·장비 로그 | 에이전트 전송 | Fluent Bit / Vector | `raw.<도메인>.logs.v1` |
| 배치 파일 (CSV 등) | 주기 적재 | Kafka Connect FilePulse / SFTP Source | 동일 |

### 6.1 Producer 표준 설정

| 설정 | 값 | 이유 |
| --- | --- | --- |
| `acks` | all | 모든 ISR 기록 후 응답, 유실 방지 |
| `enable.idempotence` | true | 재전송 시 중복 기록 방지 |
| `compression.type` | zstd (저지연 용도는 lz4) | 네트워크·디스크 절감 |
| `linger.ms` | 5\~20 | 배치 효율과 지연의 균형 |
| `batch.size` | 64\~256 KB | 처리량 향상 |
| `delivery.timeout.ms` | 120,000 | 일시 장애 시 재시도 여유 |

### 6.2 CDC 설계 원칙

- 소스 DB는 binlog(ROW) 또는 논리 복제를 활성화하고, 별도 복제 계정을 사용한다.
- 최초 적재는 증분 스냅샷(incremental snapshot)으로 운영 DB 부하를 분산한다.
- 키는 테이블 PK로 두어 레코드별 변경 순서를 보장한다.
- 스키마 변경(DDL)은 스키마 히스토리 토픽에 기록하고, 호환성이 깨지면 알람을 발생시킨다.

### 6.3 Kafka Connect 운영

- 분산 모드 워커 3대로 시작하고, Source와 Sink는 별도 Connect 클러스터로 분리해 장애 영향을 격리한다.
- 커넥터 설정은 Git으로 관리하고 REST API로 배포한다.
- 변환 오류는 `errors.tolerance=all`과 DLQ 토픽으로 격리하고, 헤더에 오류 사유를 남긴다.

## 7. 처리 계층

상태가 작은 단일 토픽 변환은 Kafka Streams로, 다중 소스 조인·이벤트 시간 윈도우·대용량 상태는 Apache Flink로 처리한다.

| 기준 | Kafka Streams | Apache Flink |
| --- | --- | --- |
| 배포 형태 | 애플리케이션 라이브러리 (별도 클러스터 없음) | 전용 클러스터 (JobManager + TaskManager, Kubernetes Operator) |
| 적합 작업 | 필터·매핑·정제, 키 단위 단순 집계 | 다중 스트림 조인, 이벤트 시간 윈도우, CEP, 대용량 상태 |
| 상태 저장 | 로컬 RocksDB + changelog 토픽 | RocksDB + 체크포인트(S3 호환 스토리지) |
| 정확히 한 번 | `processing.guarantee=exactly_once_v2` | 체크포인트 + 트랜잭션 Kafka Sink |
| 운영 부담 | 낮음 | 중간 (클러스터 운영 필요) |

### 7.1 처리 단계

1. **정제 (raw → refined)**: 필수 필드 검증, 타입·단위 표준화, `event_id` 기준 중복 제거, 개인정보 마스킹
2. **가공 (refined → curated)**: 기준 정보 조인(compact 토픽), 윈도우 집계, 이상 탐지
3. **오류 처리**: 검증 실패 메시지는 DLQ로 보내고 원본·오류 사유·발생 시각을 헤더에 남긴다.

### 7.2 설계 원칙

- 시간 기준은 이벤트 시간(`event_time`)으로 하고, 워터마크 지연 허용은 기본 30초로 둔다. 그 이후 도착분은 별도 late 토픽으로 보낸다.
- 처리 애플리케이션은 무상태(stateless)를 우선하며, 상태가 필요한 경우 체크포인트 주기 1분을 기본으로 한다.
- 컨슈머 지연(lag)이 임계치를 넘으면 처리 인스턴스를 파티션 수 한도까지 수평 확장한다.
- 하나의 애플리케이션은 하나의 컨슈머 그룹 ID를 쓰고, 그룹 ID는 `<팀>.<애플리케이션>` 형식으로 정한다.

## 8. 적재 계층

장기 보관과 대량 분석은 S3 호환 오브젝트 스토리지 위의 Apache Iceberg 테이블이, 저지연 조회는 OLAP DB가 맡는다. Kafka는 7일 버퍼 역할만 하고 원본 보관 책임은 데이터레이크로 넘긴다.

| 대상 | 용도 | 적재 방식 | 지연 목표 |
| --- | --- | --- | --- |
| 데이터레이크 (MinIO/Ceph + Iceberg) | 원본·정제 데이터 장기 보관, 배치 분석, ML 학습 데이터 | Iceberg Sink Connector 또는 Flink Iceberg Sink | 1\~5분 (커밋 주기) |
| OLAP DB (ClickHouse 등) | 실시간 대시보드, 집계 조회 | Kafka 엔진 테이블 또는 Sink Connector | 수 초 |
| 검색 엔진 (OpenSearch) | 로그 검색, 운영 분석 | OpenSearch Sink Connector | 수 초 |
| 운영 DB (PostgreSQL 등) | 서비스용 결과 테이블 | JDBC Sink (upsert) | 수 초 |

### 8.1 적재 원칙

- raw·refined 토픽은 모두 데이터레이크에 적재해 Kafka 보존 기간이 지나도 재처리할 수 있게 한다.
- Iceberg 테이블은 `event_time` 기준 일 단위로 파티셔닝하고, 작은 파일은 주기적으로 병합(compaction)한다.
- Sink는 멱등 적재(upsert 키 또는 `event_id` 중복 제거)로 재전송 시에도 결과가 같게 한다.
- Sink 장애 시 Kafka 오프셋이 커밋되지 않으므로 복구 후 이어서 적재된다. 지연이 보존 기간의 50%를 넘으면 긴급 알람을 낸다.

## 9. 신뢰성·DR

사이트 내부 장애는 RF 3 + min.insync.replicas 2로 무중단 대응하고, 사이트 전체 장애는 MirrorMaker 2로 복제한 DR 클러스터로 전환한다. 목표는 RPO 1분 이내, RTO 30분 이내다.

### 9.1 장애 유형별 대응

| 장애 유형 | 영향 | 대응 | 데이터 유실 |
| --- | --- | --- | --- |
| 브로커 1대 | 해당 리더 파티션 자동 재선출 | 자동 (수 초), 복구 후 재동기화 | 없음 |
| 디스크 1개 (JBOD) | 해당 디스크의 복제본만 오프라인 | 디스크 교체 후 자동 재복제 | 없음 |
| 랙 1개 (브로커 2대) | 파티션마다 복제본 2개 유지 | 자동, 처리량 일시 감소 | 없음 |
| KRaft 컨트롤러 1대 | 영향 없음 (과반수 2/3 유지) | 교체 후 재합류 | 없음 |
| 사이트 전체 | 운영 클러스터 중단 | DR 클러스터로 클라이언트 전환 (수동 승인) | 복제 지연분 (RPO) |

### 9.2 메시지 전달 보장

- 수집: 멱등 Producer + `acks=all` → 브로커까지 중복·유실 없음
- 처리: Kafka → Kafka 구간은 트랜잭션으로 정확히 한 번(exactly-once)
- 적재: 외부 저장소는 최소 한 번(at-least-once) + 멱등 쓰기로 중복 제거
- 컨슈머는 처리 완료 후 오프셋을 커밋하고, 자동 커밋은 사용하지 않는다. 컨슈머에서 `isolation.level=read_committed`를 설정한다.

### 9.3 멀티사이트 복제 (MirrorMaker 2)

- 구성: 운영(Active) → DR(Passive) 단방향 복제, MM2는 DR 사이트 Connect 클러스터에서 실행(pull 방식)
- 복제 대상: raw·refined·curated 토픽, 컨슈머 그룹 오프셋(체크포인트 동기화), 토픽 설정·ACL
- 토픽 이름: `IdentityReplicationPolicy`로 원본 이름을 유지해 전환 시 클라이언트 설정 변경을 최소화한다.
- 회선 대역: 평균 유입 50 MB/s(약 400 Mbps) 기준, 압축 후에도 피크를 감당하려면 사이트 간 1 Gbps 이상이 필요하다. 대역이 부족하면 복제 대상을 refined 이상으로 제한한다.
- 전환 절차: Producer 차단 → 복제 지연 확인 → DNS/부트스트랩 주소 전환 → 컨슈머 재기동 → 분기별 전환 훈련으로 검증

### 9.4 백업

- 토픽 정의·ACL·커넥터 설정은 Git이 원본이다.
- Schema Registry의 `_schemas` 토픽은 MM2 복제와 별도로 일 단위 내보내기를 보관한다.
- 데이터 자체의 장기 백업은 데이터레이크(Iceberg)가 담당한다.

## 10. 보안

모든 구간은 TLS로 암호화하고, 클라이언트는 서비스 계정별 인증과 토픽 단위 ACL로 최소 권한만 받는다.

| 영역 | 적용 방안 |
| --- | --- |
| 전송 암호화 | 클라이언트–브로커, 브로커 간, 컨트롤러 간 TLS 1.2 이상. 내부 CA로 인증서 발급, 만료 30일 전 알람 |
| 인증 | 애플리케이션: SASL/SCRAM-SHA-512 또는 mTLS. 사용자: SASL/OAUTHBEARER(사내 IdP 연동) |
| 인가 | KRaft 기본 Authorizer(StandardAuthorizer) ACL. 서비스 계정 = 애플리케이션 1개, 접두사(prefix) ACL로 도메인 단위 부여 |
| 저장 암호화 | 디스크 수준 암호화(LUKS 또는 자체 암호화 드라이브). 민감 필드는 처리 계층에서 마스킹·토큰화 |
| 네트워크 | 브로커 리스너를 내부(복제)·클라이언트·외부로 분리, 방화벽으로 허용 대역만 9092/9093 접근 |
| 감사 | 인가 로그(kafka.authorizer.logger) 수집, 관리자 작업 이력은 GitOps 커밋으로 추적 |
| 쿼터 | 클라이언트 ID별 produce/fetch 바이트 쿼터로 특정 서비스의 클러스터 독점 방지 |

- 비밀번호·키스토어 비밀번호는 설정 파일에 평문으로 두지 않고 비밀 관리 도구(Vault 등)에서 주입한다.
- 개인정보가 포함된 토픽은 데이터 분류 등급을 토픽 정의에 표기하고, 접근 승인 절차를 별도로 둔다.

## 11. 모니터링·운영

JMX 지표는 Prometheus(JMX Exporter)로 수집해 Grafana에서 보고, 컨슈머 지연은 별도 익스포터(kafka-lag-exporter 등)로 수집한다. 클러스터 관리 UI는 Kafbat UI(구 Kafka UI) 또는 AKHQ를 읽기 전용으로 제공한다.

### 11.1 핵심 지표와 알람 기준

| 지표 | 경고 | 긴급 | 의미 |
| --- | --- | --- | --- |
| UnderReplicatedPartitions | > 0, 5분 지속 | > 0, 15분 지속 | 복제 지연 또는 브로커 이상 |
| UnderMinIsrPartitionCount | — | > 0 | 해당 파티션 쓰기 불가 |
| OfflinePartitionsCount | — | > 0 | 리더 없는 파티션, 즉시 대응 |
| ActiveControllerCount (합계) | — | ≠ 1 | 컨트롤러 합의 이상 |
| 디스크 사용률 | 70% | 85% | 보존 정책 조정 또는 증설 |
| 컨슈머 지연(시간) | 5분 | 30분 | 처리 지연, 확장 필요 |
| Produce p99 지연 | 50 ms | 200 ms | 브로커 부하·디스크 병목 |
| Request handler idle 비율 | < 30% | < 10% | 스레드 포화 |
| Connect 태스크 상태 | — | FAILED | 커넥터 중단 |
| DLQ 유입량 | 평소의 3배 | 평소의 10배 | 원천 데이터 품질 이상 |

### 11.2 운영 절차

- **롤링 재시작**: 브로커 1대씩, UnderReplicatedPartitions가 0으로 돌아온 뒤 다음 브로커 진행
- **파티션 재배치**: 브로커 증설·불균형 시 Cruise Control로 계획 생성, 복제 스로틀을 걸어 업무 외 시간에 실행
- **버전 업그레이드**: 스테이징 클러스터 검증 → 컨트롤러 → 브로커 순서로 롤링, `metadata.version`은 전체 완료 후 상향
- **용량 검토**: 월 1회 유입량·디스크·파티션 추이 검토, 디스크 사용률이 3개월 내 70%에 도달할 예상이면 증설 착수
- **환경 분리**: 개발 · 스테이징 · 운영 클러스터를 분리하고, 운영 반영은 GitOps 파이프라인으로만 수행

## 12. 구축 일정 및 리스크

착수 후 16주 안에 운영 전환을 목표로 하며, 13주 차 성능·장애 검증 통과를 운영 오픈의 조건으로 둔다.

### 12.1 단계별 일정

&#91;embedded content: 구축 로드맵 · 5단계, 게이트 3개\]

검증 단계에서 2.2절 비기능 목표(처리량, 지연, 무중단)를 모두 충족해야 운영 전환에 들어간다.

### 12.2 주요 리스크

| 리스크 | 영향 | 대응 |
| --- | --- | --- |
| 실제 유입량이 가정(피크 100 MB/s)을 크게 초과 | 디스크·네트워크 부족 | PoC 실측 후 4장 산정식으로 재계산, 브로커 증설용 랙 공간 확보 |
| 원천 DB의 CDC 설정(binlog, 권한) 승인 지연 | 수집 개발 지연 | 착수 즉시 DBA 협의, 지연 시 임시 배치 적재로 대체 |
| 스키마 무단 변경 | 다운스트림 처리 장애 | 레지스트리 호환성 강제, 스키마 CI 검사 |
| 사이트 간 회선 대역 부족 | DR 복제 지연으로 RPO 초과 | 복제 대상 축소, 압축 적용, 회선 증속 검토 |
| 파티션 수 과소 설계 | 처리 확장 한계, 재설계 필요 | 성장 계수 2 적용, 분기별 처리량 재검토 |
| Kafka·Flink 운영 경험 부족 | 장애 대응 지연 | 런북 작성, 운영 교육, 초기 기술지원 계약 검토 |
