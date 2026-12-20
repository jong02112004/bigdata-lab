# 07. 증분 처리와 백필: 하루치만, 몇 번을 돌려도 같은 결과

## 한 줄 요약
대용량 파이프라인은 매번 전체를 다시 계산할 수 없습니다. **"날짜 파티션 하나"를 처리 단위로 잡고, 같은 날짜를 다시 돌려도 결과가 같게(멱등) 만들면** 증분 처리, 재처리, 백필이 전부 같은 코드로 해결됩니다. Airflow 백필과 dbt incremental로 해 본 일을 Spark·Iceberg로 옮기는 모듈입니다.

## 핵심 개념
- **처리 단위 = 파티션**: 잡은 `--date 2026-11-05` 처럼 날짜를 인자로 받고, 그날 데이터만 읽어 그날 파티션만 씁니다. Airflow의 `{{ ds }}` 와 같은 역할.
- **멱등성(idempotency)**: `INSERT` (append) 는 두 번 돌리면 두 배가 됩니다. 대신
  - **파티션 덮어쓰기** (`overwritePartitions`, Hive `INSERT OVERWRITE ... PARTITION`): 그날 파티션을 통째로 교체. 단순하고 빠름.
  - **MERGE** (모듈 05): 키 기준으로 있으면 수정, 없으면 추가. 늦게 도착하는 데이터나 상태 변경이 있을 때.
- **Dynamic partition overwrite**: `spark.sql.sources.partitionOverwriteMode=dynamic` 이 없으면 Spark가 **테이블 전체를 지우고** 하루치만 남기는 사고가 납니다. 꼭 확인할 설정.
- **백필**: 날짜 범위를 하루씩 돌리는 것. 동시 실행 수를 제한해 클러스터를 독점하지 않게.
- **적재 로그**: 원본 건수, 중복 제거 후 건수, 상태를 남겨 "적재는 성공했는데 0건" 같은 조용한 실패를 잡습니다. 수집 실행 로그에 ok/zero/mismatch/error 상태를 남기는 것과 같은 발상입니다.

## 이미 아는 것과 연결하기

| 이 모듈 | BigQuery·dbt·Airflow에서 비슷한 것 |
|---|---|
| `--date` 인자로 하루치 처리 | Airflow `ds`, dbt `var('run_date')` |
| `overwritePartitions` | BigQuery 파티션 데코레이터 `table$20261105` 덮어쓰기, dbt `insert_overwrite` |
| Iceberg `MERGE` | dbt incremental `merge` 전략 |
| `ops.load_log` | 적재 실행 로그 테이블, 데이터 품질 대시보드 |
| `backfill.sh` | Airflow 백필 |

## 읽을 자료
- Spark Dynamic Partition Overwrite: https://spark.apache.org/docs/3.5.6/configuration.html 에서 `partitionOverwriteMode` 검색
- Iceberg Spark writes (`overwritePartitions`): https://iceberg.apache.org/docs/latest/spark-writes/#overwriting-data
- Airflow SparkSubmitOperator: https://airflow.apache.org/docs/apache-airflow-providers-apache-spark/stable/operators.html

## 자기점검 질문
1. 멱등한 배치 잡이란? 왜 중요한가요?
2. 파티션 덮어쓰기와 MERGE 중 무엇을 고를지 기준은?
3. Dynamic partition overwrite를 안 켜면 무슨 일이 생기나요?
4. 3일 전 원천 데이터가 늦게 수정됐습니다. 어떻게 재처리하나요? 하위 마트까지 어떻게 전파하나요?
5. 적재 로그에 무엇을 남기면 "조용한 실패"를 잡을 수 있나요?

→ 실습: [lab.md](lab.md)
