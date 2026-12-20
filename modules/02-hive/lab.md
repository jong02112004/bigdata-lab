# 02. 실습: External 테이블 → 파티션 Parquet 테이블

준비: `docker compose --profile hive --profile trino up -d` (HiveServer2는 뜨는 데 1~2분), `/raw/events` 가 있어야 합니다.

## 1. beeline 접속

```bash
docker compose exec hiveserver2 beeline -u jdbc:hive2://localhost:10000
```
`Connected to: Apache Hive` 가 보이면 성공. 나갈 땐 `!quit`.

## 2. 블록별로 따라 하기

[lab02_hive.sql](lab02_hive.sql) 을 열어 `[1]` 부터 한 블록씩 붙여 넣습니다. 한 번에 돌리려면:
```bash
docker compose exec hiveserver2 beeline -u jdbc:hive2://localhost:10000 -f /modules/02-hive/lab02_hive.sql
```

확인할 것:
- [ ] `[1]` External 테이블 조회 결과가 나온다 (HDFS 파일은 그대로, 정의만 생김)
- [ ] `[2]` `DESCRIBE FORMATTED` 에서 **Location**, **Table Type: EXTERNAL_TABLE**, **SerDe** 를 찾았다
- [ ] `[3]` NameNode UI에서 `/user/hive/warehouse/silver.db/events_pq/` 아래 `dt=...` 폴더 3개 확인
- [ ] `[4]` `input_partitions` 가 첫 쿼리는 1개, 두 번째(함수 씌운 쿼리)는 3개 전부
- [ ] `[5]` 하루만 다시 적재해도 다른 날짜 건수는 그대로

## 3. 크기 비교 (CSV vs Parquet)

```bash
docker compose exec namenode hdfs dfs -du -s -h /raw/events /user/hive/warehouse/silver.db/events_pq
```
Parquet 쪽은 3일치·일부 컬럼이니, 공정하게 비교하려면 하루치 CSV 크기를 대략 (전체 ÷ 31)로 잡아 비교하세요.

## 4. 같은 테이블을 Trino에서 (메타스토어 공유 확인)

```bash
docker compose exec trino trino --execute "SELECT dt, count(*) FROM hive.silver.events_pq GROUP BY dt ORDER BY dt"
```
- [ ] Hive로 만든 테이블이 Trino에서 바로 보인다 → **메타스토어가 공용 카탈로그** 라는 뜻

## 기록

| 항목 | 값 |
|---|---|
| CSV 하루치(추정) / Parquet 하루치 크기 | |
| `[4]` 프루닝 O 쿼리 읽은 파티션 수 | |
| `[4]` 프루닝 X 쿼리 읽은 파티션 수 | |

한 줄 정리: 메타스토어에는 ______ 이 있고, 데이터는 ______ 에 있다.
