# 09. CDC: Debezium으로 운영 DB 변경을 실시간으로 가져오기

## 한 줄 요약
**CDC(Change Data Capture)** 는 운영 DB에서 일어난 INSERT·UPDATE·DELETE를 **변경 이벤트로 하나씩 뽑아 내는 것**입니다. **Debezium** 은 DB의 변경 로그(Postgres WAL, MySQL binlog)를 읽어 그 이벤트를 **Kafka** 로 보내는 오픈소스 도구이고, 이걸 Spark·Flink가 받아 데이터 레이크(Iceberg 등)에 반영합니다.

## 왜 쓰나: 배치 수집과 비교

| | 배치 수집 (매일 `SELECT * WHERE updated_at > 어제`) | CDC (Debezium) |
|---|---|---|
| 지연 | 시간~하루 | 초 단위 |
| 운영 DB 부담 | 큰 SELECT 가 주기적으로 | 변경 로그만 읽음 (쿼리 부담 거의 없음) |
| 삭제 감지 | 못 함 (행이 사라지면 끝) | `op = d` 이벤트로 받음 |
| 중간 상태 | 하루 사이 여러 번 바뀐 건 마지막 값만 | 모든 변경 이력 (created → paid → shipped) |
| `updated_at` 누락 | 놓침 | 상관없음 |

API로 판매채널 데이터를 주기 수집하던 경험은 **배치 수집** 쪽입니다. 대형 서비스는 자기 서비스 DB가 있으니 CDC로 가져오는 경우가 많습니다.

## 구성 요소

```
 [주문 서비스 DB: Postgres]
      │ WAL (논리 복제, wal_level=logical)
      ▼
 [Kafka Connect + Debezium Postgres Connector]   ← REST API(8083)로 커넥터 등록
      │ 테이블당 토픽 1개: shop.public.orders
      ▼
 [Kafka]  ← 이벤트를 보관 (재처리 가능)
      │
      ▼
 [Spark Structured Streaming]  foreachBatch 로 마이크로 배치마다
      ├─ iceberg.cdc.orders_changelog : 변경 이력 전부 append (Bronze)
      └─ iceberg.cdc.orders           : MERGE 로 "현재 상태" 유지 (Silver)
```

## 핵심 개념
- **Debezium 이벤트 모양**: `{"before": 변경 전 행, "after": 변경 후 행, "op": c/u/d/r, "source": {lsn, ts_ms, ...}}`
  - `c` 생성, `u` 수정, `d` 삭제, `r` 처음 연결할 때 기존 데이터를 읽은 **스냅샷**
  - 삭제 뒤에는 value가 null인 **tombstone** 메시지가 하나 더 옵니다 (Kafka 압축용). 소비자는 버림
- **초기 스냅샷 + 스트리밍**: 처음엔 테이블 전체를 `r` 로 한 번 읽고, 그 뒤엔 변경만 읽습니다.
- **Replication slot / LSN**: Postgres가 "Debezium이 어디까지 읽었는지" 기억하는 위치. 커넥터가 오래 멈추면 **WAL이 쌓여 운영 DB 디스크가 찹니다** (운영에서 가장 흔한 CDC 사고).
- **순서와 중복**: Kafka는 같은 키(order_id)는 같은 파티션으로 보내 순서를 지킵니다. 하지만 재시작하면 **같은 이벤트가 다시 올 수 있어서(at-least-once)** 소비자 쪽을 멱등하게 만들어야 합니다 → MERGE + LSN 비교.
- **한 배치에 같은 키가 여러 번**: MERGE는 소스에 같은 키가 둘 이상이면 실패합니다. 그래서 배치 안에서 키별 **마지막 LSN 하나만** 남기고 MERGE 합니다.
- **스키마 변경**: 원천 테이블에 컬럼이 추가되면 이벤트 모양이 바뀝니다. 실무에서는 Schema Registry(Avro)로 관리합니다.
- **체크포인트**: Spark가 Kafka 어디까지 처리했는지 HDFS에 기록. 잡을 껐다 켜도 이어서 읽습니다.

## 이미 아는 것과 연결하기

| 이 모듈 | GCP / 종래 경험 |
|---|---|
| Debezium | Datastream (GCP의 관리형 CDC) |
| Kafka | Pub/Sub |
| Spark Structured Streaming | Dataflow |
| changelog + MERGE 현재 상태 | dbt snapshot (변경 이력) + incremental merge (현재 상태) |
| Replication slot 지연 | 수집 지연·실패 모니터링 |

## 읽을 자료
- Debezium 아키텍처와 이벤트 구조: https://debezium.io/documentation/reference/stable/architecture.html
- Postgres 커넥터 (스냅샷, slot, 이벤트 예시): https://debezium.io/documentation/reference/stable/connectors/postgresql.html
- Structured Streaming + Kafka: https://spark.apache.org/docs/3.5.6/structured-streaming-kafka-integration.html
- foreachBatch: https://spark.apache.org/docs/3.5.6/structured-streaming-programming-guide.html#foreachbatch

## 자기점검 질문
1. CDC가 배치 수집보다 나은 점, 더 어려운 점은?
2. Debezium 이벤트의 `before`, `after`, `op` 는 각각 무엇이고, 삭제는 어떻게 표현되나요?
3. 같은 이벤트가 두 번 들어와도 결과가 같게 하려면? 순서가 뒤바뀌어 들어오면?
4. Debezium 커넥터가 하루 멈춰 있으면 원천 DB에 무슨 일이 생기나요? 어떻게 모니터링하나요?
5. 변경 이력 테이블(changelog)과 현재 상태 테이블을 둘 다 두는 이유는?
6. 원천 테이블에 컬럼이 추가되면 파이프라인 어디가 깨지나요?

→ 실습: [lab.md](lab.md)
