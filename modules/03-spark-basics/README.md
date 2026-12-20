# 03. Spark 기초: 실행 구조와 Spark UI 읽기

## 한 줄 요약
Spark는 **여러 서버의 메모리를 묶어 데이터를 나눠 처리하는 엔진**입니다. SQL(SparkSQL)로도, Python(PySpark DataFrame)으로도 같은 일을 할 수 있고, 둘은 내부에서 같은 실행 계획으로 바뀝니다. dbt가 BigQuery에 SQL을 보내 변환하던 일을, Spark에서는 Spark 잡이 직접 합니다.

## 실행 구조

```
 Driver (spark-submit 한 곳)  ── 계획 세우고 작업을 나눠 줌
    │
 Cluster Manager (Standalone / YARN / Kubernetes) ── 자원 빌려줌
    │
 Executor x N (worker 서버마다)  ── 실제로 데이터 조각(partition)을 처리
```

- **Partition**: 데이터 조각. Task 하나가 파티션 하나를 처리합니다. 파티션 수 = 병렬도.
- **Transformation vs Action**: `where`, `groupBy`, `join` 은 계획만 쌓고(**lazy**), `count`, `write`, `show` 같은 Action에서 실제 실행됩니다. BigQuery에서 쿼리를 "실행" 버튼 누를 때 도는 것과 같아요.
- **Job → Stage → Task**: Action 하나 = Job. Job은 **셔플 경계**에서 Stage로 나뉩니다. Stage 안의 Task들은 파티션 수만큼 병렬로 돕니다.
- **Narrow vs Wide**: `where`, `select` 처럼 파티션 안에서 끝나는 건 Narrow, `groupBy`, `join` 처럼 다른 파티션 데이터가 필요한 건 Wide(=셔플 발생).
- **실행 계획**: `df.explain()` 에서 `Exchange` 가 셔플입니다. Spark SQL의 최적화기(Catalyst)가 필터를 앞으로 당기고(predicate pushdown), 필요한 컬럼만 읽게(column pruning) 바꿔 줍니다.

## 이미 아는 것과 연결하기

| Spark | BigQuery |
|---|---|
| Spark UI의 Stage | 쿼리 실행 상세의 Stage (S00: Input, S01: Aggregate...) |
| Executor | 슬롯 |
| Shuffle read/write | Stage 간 "Shuffle output bytes" |
| Partition | (보이지 않음, BigQuery가 자동 결정) |

BigQuery 실행 상세 탭을 본 적 있다면 Spark UI도 같은 시선으로 볼 수 있습니다. 다른 점은 **Spark에서는 파티션 수, 메모리, Join 방식을 내가 정해야 할 때가 많다**는 것입니다.

## 읽을 자료
- Spark SQL Getting Started: https://spark.apache.org/docs/3.5.6/sql-getting-started.html
- Cluster Mode Overview (그림 한 장): https://spark.apache.org/docs/3.5.6/cluster-overview.html
- Web UI 가이드 (Jobs, Stages, SQL 탭): https://spark.apache.org/docs/3.5.6/web-ui.html

## 자기점검 질문
1. Driver와 Executor는 각각 무엇을 하나요? Driver 메모리가 부족해지는 대표 상황은? (`collect()`)
2. Lazy evaluation의 장점은?
3. Stage는 어디서 나뉘나요? 실행 계획에서 어떻게 알아보나요?
4. 입력 파티션 수는 무엇으로 정해지고, 셔플 후 파티션 수는 무엇으로 정해지나요?
5. 같은 집계를 Spark SQL과 DataFrame API로 쓰면 성능이 다른가요?

→ 실습: [lab.md](lab.md)
