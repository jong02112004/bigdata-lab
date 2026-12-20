# 03. 실습: 첫 Spark 잡과 Spark UI

준비: `docker compose --profile spark up -d`, `/raw/events` 가 있어야 합니다.

## 1. 대화형으로 맛보기 (PySpark 셸)

```bash
docker compose exec spark-master pyspark
```
```python
df = spark.read.option("header", True).csv("hdfs:///raw/events")
df.printSchema()                       # 전부 string (CSV는 타입이 없음)
df.rdd.getNumPartitions()              # 입력 파티션 수
f = df.where("event_type = 'purchase'").groupBy("brand").count()   # 아직 실행 안 됨
f.explain()                            # Exchange 찾기
f.show()                               # 이제 실행됨
spark.sql("SELECT 1").show()           # SQL도 같은 세션에서
```
셸이 열려 있는 동안 http://localhost:4040 이 이 세션의 Spark UI 입니다. `exit()` 로 종료.

## 2. 잡으로 실행하기

```bash
docker compose exec spark-master spark-submit /modules/03-spark-basics/lab03_first_job.py
```
[lab03_first_job.py](lab03_first_job.py) 는 읽기 → 변환 → 실행 계획 출력 → 실행 → Parquet 저장 순서로 돕니다.
끝나면 Spark History(http://localhost:18080) 에서 `lab03_first_job` 을 엽니다.

## 3. Spark UI 읽기 (가장 중요)

- [ ] **Jobs 탭**: Job이 몇 개 생겼나요? 각각 어떤 Action 때문인가요? (`count`, `write`, CSV 읽을 때 생기는 것도 있음)
- [ ] **Stages 탭**: `count` Job의 Stage가 2개로 나뉜 이유를 `Exchange` 와 연결해 설명할 수 있나요?
- [ ] Stage 상세에서 **Shuffle Write / Shuffle Read** 크기 확인
- [ ] Stage 상세의 **Summary Metrics** 에서 Task Duration의 Min / Median / Max 확인 (모듈 04 skew에서 다시 봄)
- [ ] **SQL / DataFrame 탭**: 쿼리 그림에서 `Scan csv` → `HashAggregate` → `Exchange` → `HashAggregate` 흐름 찾기
- [ ] **Executors 탭**: Executor 2개(워커 2대), 각 코어 수

## 4. 직접 바꿔 보기

1. `lab03_first_job.py` 를 복사해 `my_job.py` 를 만들고, **user_id별 구매 수 상위 10명** 을 구하는 코드를 추가하세요.
2. 같은 결과를 `spark.sql("...")` 로도 써 보고 `explain()` 결과가 같은지 비교하세요.
3. 데이터를 1,000만 행으로 늘려 다시 실행하고 시간과 입력 파티션 수 변화를 기록하세요.
   ```bash
   docker compose exec spark-master spark-submit /project/jobs/generate_events.py --rows 10000000 --out hdfs:///raw/events
   ```

## 기록

| 항목 | 200만 행 | 1,000만 행 |
|---|---|---|
| 입력 파티션 수 | | |
| count Job 시간 | | |
| 셔플 Write 크기 | | |
| Task 시간 Median / Max | | |

한 줄 정리: Stage는 ______ 에서 나뉜다.
