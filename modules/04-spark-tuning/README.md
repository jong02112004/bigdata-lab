# 04. Spark 튜닝: 왜 느린지 찾고 고치기

## 한 줄 요약
분산 처리가 느린 이유는 대부분 네 가지 중 하나입니다. **① 셔플이 너무 크거나 파티션 수가 안 맞음 ② Join 방식이 비효율 ③ 데이터가 한쪽으로 쏠림(skew) ④ 파일이 너무 작고 많음.** 면접에서 "대용량 처리 경험"을 물으면 결국 이 네 가지를 어떻게 알아보고 고쳤는지를 묻습니다.

## ① 셔플 파티션 수
- `spark.sql.shuffle.partitions` (기본 200): 셔플 후 파티션 수.
- **너무 많으면**: 작은 Task 수천 개 → 스케줄링 비용, 작은 출력 파일 폭증.
- **너무 적으면**: Task 하나가 너무 커서 메모리 부족, 디스크로 넘침(spill), 병렬도 낭비.
- 기준: 셔플 파티션 하나가 **100~200MB** 정도가 되게. 
- **AQE (Adaptive Query Execution, Spark 3.x 기본 켜짐)**: 실행 중 실제 크기를 보고 작은 파티션을 합쳐 줍니다. 그래도 원리는 알아야 합니다.

## ② Join 전략
| 방식 | 언제 | 비용 |
|---|---|---|
| **Broadcast Hash Join** | 한쪽이 작을 때 (기본 10MB 이하, `autoBroadcastJoinThreshold`) | 작은 쪽을 모든 Executor에 복사. 큰 쪽은 셔플 없음 → 빠름 |
| **Sort-Merge Join** | 양쪽 다 클 때 | 양쪽 다 셔플 + 정렬 → 비쌈 |

커머스에서 주문(큼) × 상품 마스터(작음) 조인은 Broadcast가 정답인 경우가 많습니다. BigQuery도 내부에서 같은 판단(broadcast vs hash join)을 합니다.

## ③ 쏠림 (Data Skew)
- 특정 키(인기 상품, 대형 셀러, null 값)에 데이터가 몰리면 그 키를 맡은 Task 하나만 오래 돕니다. 전체 시간 = 가장 느린 Task 시간.
- **알아보는 법**: Spark UI Stage 상세의 Task Duration **Max가 Median의 수 배 이상**, Shuffle Read 크기도 한 Task만 큼.
- **고치는 법**
  1. AQE skew join (`spark.sql.adaptive.skewJoin.enabled`): 큰 파티션을 자동으로 쪼갬
  2. **Salting**: 쏠린 키에 0~N 난수를 붙여 여러 Task로 나누고, 반대편은 N배 복제
  3. 쏠린 키(예: null)를 따로 떼어 처리 후 합치기
  4. 애초에 Broadcast로 셔플을 없애기

## ④ 작은 파일 문제
- 파일이 많으면: 파일 열기·메타데이터 조회 비용, NameNode 메모리 부담, Task 수 폭증.
- 원인: 셔플 파티션 200 × 날짜 파티션 30 = 쓰기 한 번에 파일 6,000개, 혹은 잦은 증분 적재.
- 해결: 쓰기 전 `repartition("dt")` / `coalesce(n)`, AQE 파티션 병합, Iceberg `rewrite_data_files` (모듈 05).

## 그 밖에 알아둘 것
- **캐시**: 같은 DataFrame을 여러 번 쓰면 `cache()`. 한 번만 쓰면 오히려 손해.
- **Spill**: Stage 상세의 "Spill (Memory/Disk)" 가 보이면 파티션당 데이터가 메모리보다 큼 → 파티션 수 늘리기.
- **Predicate/Projection pushdown**: Parquet에서 필요한 컬럼·행만 읽기. `SELECT *` 지양은 BigQuery와 같은 이유.

## 읽을 자료
- Performance Tuning (AQE, Join 힌트): https://spark.apache.org/docs/3.5.6/sql-performance-tuning.html
- Spark 설정 목록에서 `spark.sql.adaptive.*` 항목: https://spark.apache.org/docs/3.5.6/configuration.html#runtime-sql-configuration

## 자기점검 질문
1. 어떤 Spark 잡이 갑자기 느려졌습니다. Spark UI에서 무엇을 어떤 순서로 보나요?
2. shuffle.partitions 값을 어떻게 정하나요?
3. Broadcast Join이 오히려 문제를 일으키는 경우는? (작다고 생각한 테이블이 커졌을 때, Driver 메모리)
4. Skew를 Spark UI에서 어떻게 알아보고, 어떤 방법으로 해결하나요? 각 방법의 단점은?
5. 작은 파일 문제가 HDFS와 쿼리 성능에 각각 어떤 영향을 주나요?
6. BigQuery에서 비슷한 문제를 겪은 적이 있나요? (스캔 바이트, 파티션·클러스터링, 비용) 그때 고친 방법을 Spark 용어로 바꿔 말해 보세요.

→ 실습: [lab.md](lab.md)
