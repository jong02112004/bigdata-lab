# 06. Trino: 대화형 MPP SQL 엔진

## 한 줄 요약
Trino(옛 이름 PrestoSQL)는 **데이터를 옮기지 않고, 있는 곳(HDFS, S3, MySQL, Kafka ...)에서 바로 SQL로 빠르게 조회하는 엔진**입니다. 카카오·당근·토스 같은 곳에서 분석가·엔지니어가 매일 쓰는 "사내 BigQuery 콘솔" 역할을 하는 경우가 많습니다. Impala도 같은 자리(Hadoop 위 대화형 SQL)에 있는 엔진입니다.

## MPP (Massively Parallel Processing) 구조

```
 Coordinator ── SQL 파싱, 실행 계획, 작업 분배, 결과 모으기
     │
 Worker x N ── 각자 데이터 조각(split)을 읽고, Stage끼리 메모리로 바로 데이터를 넘김
```
- **Spark와 차이**: Trino는 중간 결과를 디스크에 거의 쓰지 않고 **메모리 파이프라인**으로 흘려 보냅니다. 그래서 몇 초짜리 대화형 조회에 강하고, 대신 메모리를 넘는 초대형 배치나 중간에 Worker가 죽는 상황에는 약합니다(그래서 대형 배치는 Spark).
- **커넥터/카탈로그**: `hive`, `iceberg`, `mysql` 처럼 저장소마다 커넥터를 붙여 `카탈로그.스키마.테이블` 로 부릅니다. **서로 다른 저장소끼리 JOIN** 도 됩니다(federated query).
- **Split**: Trino가 읽는 데이터 단위 (파일 또는 파일의 일부). Spark의 파티션, HDFS의 블록과 연결됩니다.

## Spark vs Trino vs Hive, 언제 무엇을

| | Trino / Impala | Spark (SparkSQL) | Hive |
|---|---|---|---|
| 주 용도 | 대화형 분석, 대시보드, 애드혹 | 대용량 배치 ETL, 복잡한 변환, ML | 메타스토어, 레거시 배치 |
| 응답 | 초~분 | 분~시간 | 분~시간 |
| 장애 내성 | 약함 (쿼리 재시작) | 강함 (Task 재시도) | 강함 |
| BigQuery에 빗대면 | 콘솔에서 바로 치는 조회 | 스케줄된 대형 변환 잡 | 테이블 목록(메타데이터) |

면접에서 "왜 이 작업은 Trino, 이건 Spark로 했나요?"를 설명할 수 있으면 "MPP 엔진 활용" 우대사항을 충분히 말한 겁니다.

## 핵심 도구: EXPLAIN ANALYZE
쿼리를 실제로 돌리고 Stage별 **Input rows / bytes, CPU 시간, 메모리, Filtered %** 를 보여 줍니다. BigQuery 실행 상세와 같은 용도입니다. 파티션 프루닝이 됐는지, 어떤 Join 분배(`REPLICATED` = broadcast, `PARTITIONED` = 셔플)를 썼는지 여기서 확인합니다.

## 읽을 자료
- Trino 개념 (Coordinator, Worker, Split, Stage): https://trino.io/docs/current/overview/concepts.html
- Hive 커넥터: https://trino.io/docs/current/connector/hive.html
- Iceberg 커넥터: https://trino.io/docs/current/connector/iceberg.html
- EXPLAIN ANALYZE: https://trino.io/docs/current/sql/explain-analyze.html

## 자기점검 질문
1. MPP 엔진이란? Trino와 Spark의 실행 방식 차이를 한 문장으로.
2. Trino가 대화형 조회에 빠른 이유와, 대형 배치에 Spark를 쓰는 이유는?
3. 카탈로그/커넥터 구조의 장점은?
4. EXPLAIN ANALYZE 결과에서 파티션 프루닝이 됐는지 어떻게 확인하나요?
5. Trino의 Join 분배 방식 두 가지(REPLICATED, PARTITIONED)는 Spark의 무엇과 대응하나요?

→ 실습: [lab.md](lab.md)
