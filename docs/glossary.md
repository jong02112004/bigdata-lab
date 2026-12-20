# GCP ↔ Hadoop Ecosystem 대응표

이미 아는 도구에 빗대어 새 용어를 붙잡기 위한 표입니다. 1:1로 똑같지는 않으니 "비슷한 역할" 정도로 보세요.

## 저장·테이블

| Hadoop / 오픈소스 | 역할 | GCP에서 비슷한 것 | 다른 점 |
|---|---|---|---|
| HDFS | 분산 파일 저장 | GCS | HDFS는 서버 디스크를 직접 묶음. 계산 서버와 저장 서버가 같음(데이터 지역성) |
| NameNode / DataNode | 파일 목록 관리 / 블록 저장 | (GCS 내부) | NameNode 메모리가 파일 수 한계를 정함 → 작은 파일 문제 |
| 블록 (128MB) | 저장·병렬 처리 단위 | (보이지 않음) | 블록 수 = 기본 Task 수 |
| Hive Metastore | 테이블 이름·스키마·위치·파티션 목록 | BigQuery 데이터셋 메타데이터, Dataplex/Data Catalog | Spark·Trino·Hive가 공유 |
| Hive External table | 파일 위에 정의만 | BigQuery 외부 테이블 (GCS) | |
| Hive 파티션 (`dt=` 폴더) | 날짜별 폴더 | BigQuery 파티션 테이블 | 파티션 컬럼에 함수 쓰면 프루닝 깨짐 |
| Parquet / ORC | 열 기반 파일 포맷 | BigQuery 내부 저장(Capacitor) | |
| Iceberg / Delta / Hudi | 트랜잭션·스냅샷 있는 테이블 포맷 | BigQuery 테이블 자체, BigLake Iceberg 테이블 | 유지보수(compaction, expire)를 직접 |

## 처리 엔진

| Hadoop / 오픈소스 | 역할 | GCP에서 비슷한 것 | 다른 점 |
|---|---|---|---|
| YARN | CPU·메모리를 작업에 나눠 줌 | BigQuery 슬롯 할당, Cloud Run 인스턴스 | 큐·우선순위를 직접 설정 |
| MapReduce | Map → Shuffle → Reduce 배치 | (BigQuery 내부 실행) | 단계마다 디스크 → 느림, 지금은 거의 안 씀 |
| Spark / SparkSQL | 메모리 기반 분산 처리, 배치 ETL | Dataproc Spark, dbt + BigQuery 변환 | 파티션 수·메모리·Join 방식을 직접 조정 |
| Hive (HiveServer2) | SQL → 배치 잡으로 실행 | BigQuery (배치 쿼리) | 느림, 지금은 메타스토어 역할이 더 큼 |
| Trino / Presto | 대화형 MPP SQL, 여러 저장소 연결 | BigQuery 대화형 쿼리, BigQuery Omni | 메모리 파이프라인, 장애 시 쿼리 재시작 |
| Impala | Hadoop 위 대화형 MPP SQL | BigQuery 대화형 쿼리 | Cloudera 계열에서 주로 사용 |
| Kafka | 이벤트 스트림 (재처리 가능한 로그) | Pub/Sub | 보관 기간 동안 처음부터 다시 읽을 수 있음 |
| Debezium | DB 변경 로그 → Kafka (CDC) | Datastream | 커넥터·slot 을 직접 운영 |
| Spark Structured Streaming | 마이크로 배치 스트림 처리 | Dataflow | 체크포인트로 이어서 처리 |
| Airflow | 오케스트레이션 | Cloud Composer | |

## 실행 단위

| Spark | Trino | BigQuery |
|---|---|---|
| Job (Action 하나) | Query | Query job |
| Stage (셔플 경계) | Stage (Fragment) | Stage (S00, S01...) |
| Task (파티션 하나 처리) | Task / Split | Worker 단위 작업 |
| Executor | Worker | 슬롯 |
| Shuffle | Exchange | Shuffle |
| Broadcast Hash Join | REPLICATED join | Broadcast join |
| Sort-Merge Join | PARTITIONED join | Hash join (셔플) |
