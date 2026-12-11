# Apache Kafka 기반 Data Pipeline 구성 설계서

## 1. 개요 및 설계 목표

본 문서는 대용량 실시간 및 준실시간 데이터를 안정적으로 수집, 가공, 적재하기 위한 **Apache Kafka 기반 데이터 파이프라인 아키텍처**의 표준 구성 설계를 정의합니다.

* **고가용성(High Availability):** 브로커 및 주요 컴포넌트의 다중화로 단일 장애점(SPOF) 제거
* **데이터 정합성(Data Integrity):** At-least-once 및 Exactly-once(EOS) 보장을 통한 데이터 유실 및 중복 최소화
* **확장성(Scalability):** 데이터 트래픽 증가에 따른 브로커, 파티션, 컨슈머의 수평적 확장(Scale-out) 지원
* **운영 관측성(Observability):** 지연(Lag), 처리량(Throughput), 에러율에 대한 실시간 모니터링 및 알람 체계 구축

---

## 2. 전체 아키텍처 구성

### 2.1 데이터 흐름 (Data Flow)

1. **Source Layer:** 애플리케이션 로그, RDBMS 변경 이력(CDC), IoT/이벤트 스트림
2. **Ingestion Layer:** Kafka Producer, Debezium(CDC), Kafka Connect(Source)
3. **Message Broker Layer:** Kafka Cluster (KRaft 모드 기반 브로커 및 컨트롤러), Schema Registry
4. **Processing Layer:** Kafka Streams 또는 Apache Flink (실시간 필터링, 집계, 조인)
5. **Sink / Storage Layer:** Kafka Connect(Sink)를 통한 Data Lake(S3/Iceberg), Data Warehouse(BigQuery/Snowflake), 검색엔진(Elasticsearch) 적재

---

## 3. 컴포넌트별 상세 설계

### 3.1 Kafka Cluster (Broker & Controller)

* **클러스터 모드:** ZooKeeper 의존성을 제거한 **KRaft (Kafka Raft) 모드** 적용 (Kafka 3.x / 4.x 표준)
* **브로커 구성:** 최소 3대 이상(홀수 권장), 가용 영역(AZ) 분산 배치
* **핵심 설정 (Server Properties):**

| 파라미터 | 권장 설정값 | 설명 및 설정 근거 |
| --- | --- | --- |
| `default.replication.factor` | `3` | 브로커 1~2대 장애 시에도 데이터 유실 방지 |
| `min.insync.replicas` | `2` | `acks=all`과 조합하여 최소 2개 복제본 동기화 보장 |
| `unclean.leader.election.enable` | `false` | 동기화되지 않은 팔로워의 리더 선출 방지(유실 차단) |
| `log.retention.hours` | `168` (7일) | 장애 복구 및 재처리(Replay) 여유 시간 확보 |
| `compression.type` | `producer` (zstd/lz4) | 네트워크 대역폭 및 디스크 I/O 절감 |

### 3.2 토픽(Topic) 및 파티션(Partition) 설계

* **네이밍 규칙:** `<도메인>.<서비스명>.<데이터유형>.<버전>` (예: `commerce.order.created.v1`)
* **파티션 산정 기준:**

$$\text{파티션 수} = \max\left(\frac{\text{목표 처리량}}{\text{단일 파티션 Producer 처리량}}, \frac{\text{목표 처리량}}{\text{단일 파티션 Consumer 처리량}}\right)$$


* 향후 트래픽 증가를 고려하여 초기 산정치의 1.5~2배로 여유 있게 설정하되, 과도한 파티션 생성으로 인한 파일 핸들 및 복구 시간 증가 주의


* **파티션 키(Partition Key) 전략:**
* 순서 보장이 필요한 경우: 엔티티 식별자(예: `user_id`, `order_id`) 사용
* 균등 분산이 중요한 경우: 키 미지정(Sticky Partitioner 활용) 또는 복합 키 사용



### 3.3 Producer 및 Consumer 설계

#### Producer 설정

* **전송 보장:** `acks=all`, `enable.idempotence=true` (중복 전송 방지 및 순서 보장)
* **배치 최적화:** `linger.ms=10~50`, `batch.size=65536` (64KB), `compression.type=zstd`
* **재시도 정책:** `retries=2147483647`, `delivery.timeout.ms=120000`

#### Consumer 설정

* **컨슈머 그룹:** 목적(DW 적재, 실시간 알림, 분석 등)별로 독립된 `group.id` 할당
* **오프셋 관리:** `enable.auto.commit=false` 설정 후 비즈니스 로직 처리 완료 시점에 수동 커밋(`commitSync` 또는 `commitAsync`)
* **리밸런싱 최소화:** `partition.assignment.strategy=CooperativeStickyAssignor` 적용, `max.poll.interval.ms`를 실제 처리 시간보다 넉넉하게 설정

### 3.4 Schema Registry 및 데이터 직렬화

* **직렬화 포맷:** **Avro** 또는 **Protobuf** 채택 (JSON 대비 페이로드 크기 축소 및 스키마 강제)
* **호환성 정책(Compatibility):** `BACKWARD` (신규 컨슈머가 이전 스키마 데이터를 읽을 수 있도록 보장) 또는 `FULL` 적용

---

## 4. 장애 대응 및 예외 처리 (Fault Tolerance)

### 4.1 Dead Letter Queue (DLQ) 패턴

* 역직렬화 오류나 비즈니스 검증 실패 등 재시도로 해결되지 않는 메시지(Poison Pill)는 별도 DLQ 토픽(`<원본토픽>.dlq`)으로 격리하여 전체 파이프라인 블로킹 방지
* DLQ 메시지의 헤더(Header)에 원본 토픽, 파티션, 오프셋, 에러 스택 트레이스 기록

### 4.2 재처리(Replay) 및 백프레셔(Backpressure)

* **재처리:** 컨슈머 장애 복구 후 특정 타임스탬프 또는 오프셋으로 리셋(`kafka-consumer-groups.sh --reset-offsets`)하여 데이터 재적재
* **백프레셔:** 컨슈머 처리 속도 저하 시 `pause()` / `resume()` API를 활용해 폴링 속도를 제어하거나 KEDA(Kubernetes Event-driven Autoscaling)를 통해 컨슈머 파드(Pod) 오토스케일링 수행

---

## 5. 보안 및 모니터링

### 5.1 보안 (Security)

* **전송 구간 암호화:** TLS/SSL 적용
* **인증(Authentication):** SASL/SCRAM-SHA-512 또는 mTLS 적용
* **인가(Authorization):** Kafka ACL을 통해 서비스 계정별로 특정 토픽에 대한 `READ`, `WRITE`, `DESCRIBE` 최소 권한 부여

### 5.2 모니터링 지표 (Metrics & Alerting)

* **수집 스택:** JMX Exporter + Prometheus + Grafana
* **주요 알람 임계치:**
* **Broker:** `UnderReplicatedPartitions > 0` (즉시 알람), `OfflinePartitionsCount > 0` (긴급 알람), 디스크 사용률 80% 초과
* **Consumer:** `Consumer Lag` 급증 또는 특정 시간 이상 정체(Stuck) 상태 지속
* **Connect:** Connector 또는 Task 상태가 `FAILED`로 전환 시



---

## 6. 인프라 사이징 체크리스트 (구축 전 확인사항)

1. **네트워크 대역폭:** 유입 트래픽 $\times$ (1 + Replication Factor + Consumer 그룹 수)를 수용할 수 있는 NIC 대역폭 확보 여부
2. **스토리지 I/O 및 용량:** 일일 유입량 $\times$ Replication Factor $\times$ 보관 일수(Retention) $\times$ 1.3(버퍼) 기준 디스크 산정
3. **메모리(RAM):** JVM Heap(보통 6~8GB 고정) 외 나머지 메모리를 OS Page Cache에 충분히 할당할 수 있는지 여부