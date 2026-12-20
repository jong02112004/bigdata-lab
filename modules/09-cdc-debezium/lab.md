# 09. 실습: Postgres → Debezium → Kafka → Spark → Iceberg

준비 (모듈 00만 끝냈으면 바로 할 수 있습니다. 01~07과 독립적)
```bash
cd ~/bigdata-lab/infra
docker compose --profile spark build              # Kafka 연동 jar 가 추가돼서 한 번 다시 빌드
docker compose --profile spark --profile trino --profile cdc up -d
```
CDC 프로필은 `source-db`(주문 DB), `kafka`, `connect`(Debezium) 를 띄웁니다. 메모리 약 1.5GB가 더 듭니다.

## 1. 원천 DB 보기
```bash
docker compose exec source-db psql -U shop -d shop -c "SELECT status, count(*) FROM orders GROUP BY status"
docker compose exec source-db psql -U shop -d shop -c "SHOW wal_level"
```
- [ ] 주문 100건, `wal_level = logical`

## 2. Debezium 커넥터 등록
Kafka Connect는 REST API로 커넥터를 관리합니다. 설정 파일: [infra/cdc/register-connector.json](../../infra/cdc/register-connector.json)
```bash
docker compose exec connect curl -s -X POST -H "Content-Type: application/json" \
  --data @/cdc/register-connector.json http://localhost:8083/connectors
docker compose exec connect curl -s http://localhost:8083/connectors/shop-orders/status
```
- [ ] connector, task 둘 다 `RUNNING`
- [ ] 원천 DB에 replication slot 이 생겼는지: `docker compose exec source-db psql -U shop -d shop -c "SELECT slot_name, active, confirmed_flush_lsn FROM pg_replication_slots"`

## 3. Kafka 에 온 이벤트 보기
```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 \
  --topic shop.public.orders --from-beginning --max-messages 2
```
- [ ] 토픽 `shop.public.orders`
- [ ] 이벤트에서 `before`(null), `after`, `op: "r"`(스냅샷), `source.lsn` 찾기

**터미널을 하나 더 열어** 소비자를 켜 둔 채로 다음 단계를 하면 변경이 실시간으로 찍히는 걸 볼 수 있습니다.
```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic shop.public.orders
```

## 4. 원천에서 변경 만들기
[changes.sql](changes.sql): 주문 생성 3건, 결제·배송 상태 변경, 금액 정정, 삭제 1건
```bash
docker compose exec source-db psql -U shop -d shop -f /modules/09-cdc-debezium/changes.sql
```
- [ ] 소비자 터미널에 `op: "c"`, `"u"`(before/after 둘 다 있음), `"d"`(after가 null), 그리고 그 뒤의 `null`(tombstone) 확인

## 5. Spark 스트리밍으로 Iceberg에 반영
[lab09_cdc_to_iceberg.py](lab09_cdc_to_iceberg.py)
```bash
# 지금까지 쌓인 이벤트만 처리하고 종료
docker compose exec spark-master spark-submit /modules/09-cdc-debezium/lab09_cdc_to_iceberg.py --once
```
```bash
docker compose exec trino trino --execute "SELECT status, count(*) FROM iceberg.cdc.orders GROUP BY 1 ORDER BY 1"
docker compose exec source-db psql -U shop -d shop -c "SELECT status, count(*) FROM orders GROUP BY 1 ORDER BY 1"
docker compose exec trino trino --execute "SELECT order_id, op, before_status, after_status, lsn FROM iceberg.cdc.orders_changelog WHERE order_id IN (1,3) ORDER BY lsn"
```
- [ ] 원천 DB와 `iceberg.cdc.orders` 의 상태별 건수가 같다
- [ ] 1번 주문 이력: r(created) → u(paid) → u(shipped)
- [ ] 3번 주문은 현재 상태 테이블에서 사라지고, changelog 에는 `d` 가 남아 있다

## 6. 실시간으로 돌려 보기
```bash
# 10초마다 마이크로 배치. 켜 둔 채로 다른 터미널에서 원천 DB 를 바꿔 보세요. 끝낼 땐 Ctrl+C
docker compose exec spark-master spark-submit /modules/09-cdc-debezium/lab09_cdc_to_iceberg.py
```
```bash
docker compose exec source-db psql -U shop -d shop -c "UPDATE orders SET status='cancelled', updated_at=now() WHERE order_id=4"
```
- [ ] `[batch N] events=1 ops={'u': 1}` 가 찍히고, 10초쯤 뒤 Trino 에서 4번 주문이 cancelled
- [ ] Spark UI(http://localhost:4040) → **Structured Streaming** 탭에서 Input Rate, Process Rate, Batch Duration 보기

## 7. 장애 실험
1. **소비자 재시작**: 스트리밍 잡을 Ctrl+C로 끄고 원천에 변경 5건 → 다시 켜기. 체크포인트 덕에 빠진 것 없이 이어서 처리되는지 확인
2. **커넥터 정지**: `docker compose stop connect` → 원천에 변경 몇 건 → `SELECT slot_name, active, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)) AS lag FROM pg_replication_slots` 로 **밀린 WAL 크기** 확인 → `docker compose start connect` 후 따라잡는지
3. **중복 재처리**: `--reset` 으로 테이블·체크포인트를 지우고 `--once` 다시 → Kafka 에 남은 이벤트로 같은 결과가 재구성되는지 (Kafka 가 "다시 읽을 수 있는 원본" 역할)
4. **컬럼 추가**: `ALTER TABLE orders ADD COLUMN coupon_code VARCHAR(20)` 후 쿠폰 넣은 주문 INSERT → 이벤트에 새 필드가 오는지, 스트리밍 잡은 어떻게 되는지(무시되는지) 관찰하고 대응 방법 적기

## 처음부터 다시 하려면
```bash
docker compose exec connect curl -s -X DELETE http://localhost:8083/connectors/shop-orders
docker compose rm -sf source-db kafka connect && docker compose --profile cdc up -d
# 커넥터 재등록(2번) 후 --reset 으로 Spark 잡 실행
```

## 기록

| 항목 | 값 |
|---|---|
| 원천 변경 → Iceberg 반영까지 걸린 시간 (6번) | |
| 커넥터 정지 중 밀린 WAL 크기 (7-2) | |
| 컬럼 추가 시 동작과 대응 (7-4) | |
