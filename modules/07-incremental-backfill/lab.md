# 07. 실습: 일 배치 잡, 재실행, 백필

준비: `docker compose --profile spark --profile trino up -d`, `/raw/events` 가 있어야 합니다.

## 1. 랜딩 구조 만들기
수집 시스템이 매일 `dt=YYYY-MM-DD` 폴더에 파일을 떨어뜨리는 상황을 만듭니다.
```bash
docker compose exec spark-master spark-submit /modules/07-incremental-backfill/lab07_land_by_date.py
docker compose exec namenode hdfs dfs -ls /landing/events | head
```

## 2. 하루치 처리
```bash
docker compose exec spark-master spark-submit /modules/07-incremental-backfill/lab07_daily_load.py --date 2026-11-01
```
[lab07_daily_load.py](lab07_daily_load.py) 는 Bronze(CSV) → Silver(`iceberg.silver.events`) → Gold(`iceberg.gold.daily_funnel`) → 적재 로그(`iceberg.ops.load_log`) 순서로 돕니다.

## 3. 멱등성 확인: 같은 날짜를 두 번
```bash
docker compose exec spark-master spark-submit /modules/07-incremental-backfill/lab07_daily_load.py --date 2026-11-01
docker compose exec trino trino --execute "SELECT dt, count(*) FROM iceberg.silver.events GROUP BY dt"
```
- [ ] 두 번 돌려도 건수가 같다

## 4. 백필
```bash
docker compose exec spark-master bash /modules/07-incremental-backfill/backfill.sh 2026-11-02 2026-11-07
docker compose exec trino trino --execute "SELECT dt, raw_rows, dedup_rows, duplicates, status FROM iceberg.ops.load_log ORDER BY run_at"
```
- [ ] 날짜마다 중복이 0.5% 안팎 제거됐다
- [ ] `iceberg.gold.daily_funnel` 에서 브랜드별 view→purchase 전환율 조회

## 5. 일부러 사고 내 보기
1. `lab07_daily_load.py` 에서 `.config("spark.sql.sources.partitionOverwriteMode", "dynamic")` 줄을 주석 처리하고, **Silver를 `overwritePartitions()` 대신 `.write.mode("overwrite").insertInto("iceberg.silver.events")`** 로 바꿔 11/03 만 돌려 보세요. 다른 날짜가 어떻게 되나요? 확인 후 원래대로 돌리고 백필로 복구.
2. 없는 날짜(`--date 2026-12-31`)를 돌리면? 에러가 나는 게 나은지, `zero` 로그를 남기는 게 나은지 생각해 보고 코드를 고쳐 보세요.

## 6. Airflow로 묶기 (참고)
[dag_daily_events.py](dag_daily_events.py) 는 이 잡을 Airflow에 올릴 때의 모양을 보여 주는 **참고용 DAG** 입니다. 이 레포의 Docker 환경에는 Airflow가 들어 있지 않습니다. 캡스톤에서 Airflow까지 붙이고 싶다면 [공식 docker-compose](https://airflow.apache.org/docs/apache-airflow/stable/howto/docker-compose/index.html)를 `bigdatalab` 네트워크에 연결해서 쓰세요.

## 기록

| 날짜 | raw | silver | 중복 제거 |
|---|---|---|---|
| 2026-11-01 | | | |
| ... | | | |

사고 실험 1의 결과와 원인 (내 말로):
