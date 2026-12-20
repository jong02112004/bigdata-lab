# 06. 실습: Trino로 Hive·Iceberg 테이블 조회하고 계획 읽기

준비: 모듈 02의 `hive.silver.events_pq`, 모듈 05의 `iceberg.lab05.events` 가 있어야 합니다.
`docker compose --profile trino up -d`

## 1. Trino CLI

```bash
docker compose exec trino trino
```
```sql
SHOW CATALOGS;
SHOW TABLES FROM hive.silver;
```
나갈 땐 `quit`. 웹 UI(http://localhost:8081)에서 방금 쿼리들의 실행 기록을 볼 수 있습니다.

## 2. 블록별로 실행

[lab06_trino.sql](lab06_trino.sql) 의 `[1]` ~ `[6]` 을 하나씩 붙여 넣습니다.

- [ ] `[2]` Hive로 만든 테이블이 그대로 조회됨
- [ ] `[3]` 첫 쿼리 `Input: 64,xxx rows` (하루치), 두 번째는 세 날짜 전체를 읽고 `Filtered: 66%` 정도
- [ ] `[4]` Iceberg 메타데이터 테이블 조회 (`"events$snapshots"`)
- [ ] `[5]` hive 카탈로그와 iceberg 카탈로그를 JOIN, 건수 일치 확인
- [ ] `[6]` approx_distinct 오차율 계산: (exact - approx) / exact

## 3. 같은 쿼리, Spark vs Trino

같은 집계를 두 엔진에서 돌려 시간(벽시계)을 비교합니다.
```bash
time docker compose exec -T trino trino --execute "SELECT brand, count(*), sum(price) FROM iceberg.lab05.events GROUP BY brand"
time docker compose exec -T spark-master spark-sql -e "SELECT brand, count(*), sum(price) FROM iceberg.lab05.events GROUP BY brand"
```
- [ ] Spark 쪽 시간에는 **Spark 앱을 띄우는 시간**(수 초)이 포함됨. 대화형 조회에 Trino를 쓰는 이유를 숫자로 확인
- [ ] 웹 UI(8081)에서 Trino 쿼리의 Stage, Split 수 확인

## 4. 도전 과제
1. `EXPLAIN` (ANALYZE 없이) 로 [5]의 JOIN 계획을 보고 `Distribution: REPLICATED` 인지 `PARTITIONED` 인지 찾기
2. `SET SESSION join_distribution_type = 'PARTITIONED';` 후 같은 쿼리 EXPLAIN ANALYZE 비교
3. 메타스토어 DB(Postgres)를 Trino로 직접 조회해 보기
   ```bash
   cp ~/bigdata-lab/infra/trino/catalog/postgresql.properties.example ~/bigdata-lab/infra/trino/catalog/postgresql.properties
   cd ~/bigdata-lab/infra && docker compose restart trino
   docker compose exec trino trino --execute "SELECT tbl_name, tbl_type FROM postgresql.public.tbls"
   ```
   → **메타스토어가 실제로 무엇을 저장하는지** 눈으로 확인 (Iceberg 테이블도 EXTERNAL_TABLE 로 등록돼 있음)

## 기록

| 항목 | 값 |
|---|---|
| `[3]` 프루닝 O Input rows / 프루닝 X Input rows | |
| approx_distinct 오차율 | |
| 같은 집계 Trino / Spark 시간 | |
