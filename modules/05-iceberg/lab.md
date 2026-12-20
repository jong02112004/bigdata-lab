# 05. 실습: 스냅샷, MERGE, 타임 트래블, compaction

준비: `docker compose --profile spark --profile trino up -d`, `/raw/events` 가 있어야 합니다.

## 1. spark-sql 열고 블록별로 실행

```bash
docker compose exec spark-master spark-sql
```
[lab05_iceberg.sql](lab05_iceberg.sql) 의 `[0]` 부터 하나씩 붙여 넣습니다. 한 번에 돌리려면:
```bash
docker compose exec spark-master spark-sql -f /modules/05-iceberg/lab05_iceberg.sql
```

## 2. 확인할 것

- [ ] `[1]` 테이블 만든 직후 NameNode UI `/user/iceberg/warehouse/lab05.db/events/` 에 `metadata/` 폴더만 있음
- [ ] `[2]` 적재 후 `data/event_ts_day=.../` 폴더와 `metadata/` 안의 `*.metadata.json`, `snap-*.avro` 파일 확인
- [ ] `[3]` snapshots 1개, partitions 3개
- [ ] `[4]` MERGE 후 snapshots 2개. `added` 가 11/4 하루치에 가깝고 11/3 은 거의 안 늘어난 이유 설명하기
- [ ] `[5]` 첫 snapshot_id 를 넣어 `VERSION AS OF` 실행 → MERGE 전 건수가 나오는지
- [ ] `[6]` 컬럼 추가 후 data 폴더의 파일이 그대로인지 (재작성 없음)
- [ ] `[7]` files_before 가 수십~백여 개, files_after 가 4개 전후
- [ ] `[8]` 스냅샷이 2개만 남음

## 3. Trino에서 같은 테이블 보기
```bash
docker compose exec trino trino --execute 'SELECT snapshot_id, operation, committed_at FROM iceberg.lab05."events$snapshots"'
```

## 4. 도전 과제
1. `DELETE FROM iceberg.lab05.events WHERE brand = 'acer'` 후 snapshots 의 operation 과 `files` 개수 변화 보기
2. 1번을 `VERSION AS OF` 로 되돌려 조회한 뒤, `CALL iceberg.system.rollback_to_snapshot('lab05.events', <id>)` 로 실제 롤백
3. `ALTER TABLE iceberg.lab05.events REPLACE PARTITION FIELD event_ts_day WITH hours(event_ts)` 로 파티션 진화 후 새 데이터 넣고 폴더 구조 비교

## 기록

| 항목 | 값 |
|---|---|
| 첫 적재 후 파일 수 | |
| compaction 후 파일 수 | |
| MERGE 로 추가된 행 수 / 원본 11/3~11/4 행 수 | |
| 타임 트래블 결과 (MERGE 전 / 후 건수) | |
