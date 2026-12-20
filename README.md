# bigdata-lab

BigQuery·dbt·Airflow 로 데이터 일을 해 온 사람이 **Hadoop Ecosystem과 분산 처리 엔진(Spark, Hive, Trino)** 을 직접 손으로 익히기 위한 학습·실습 레포입니다.
모든 실습은 내 PC의 Docker 위에서 **무료로** 돌아갑니다.

> 목표: 대형 서비스 데이터 직무 공고의 우대사항
> "대규모 병렬 처리 엔진(Trino, Impala, Hive, SparkSQL) 활용", "Hadoop Ecosystem 데이터 업무", "대용량 데이터 처리", "CDC(Debezium) 파이프라인"
> 를 **개념 설명 + 직접 돌려 본 결과 + 튜닝 전후 숫자** 로 말할 수 있게 되는 것.

## 진행 방법

각 모듈은 두 파일로 되어 있습니다.

- `README.md` = **학습**. 개념, 이미 아는 GCP 도구와의 대응, 꼭 읽을 공식 문서, 스스로 답해 볼 질문
- `lab.md` = **실습**. 따라 치는 명령, 확인할 화면, 결과 기록란

순서: **학습(README) 읽기 → 실습(lab) 따라 하기 → 기록란 채우기 → 자기점검 질문에 소리 내어 답해 보기**.
기록란과 자기점검 답이 쌓이면 그대로 면접 준비 자료가 됩니다.

## 커리큘럼 (하루 1~2시간 기준 약 3주)

| 주차 | 모듈 | 배우는 것 | 시간 |
|---|---|---|---|
| 1주 | [00 환경 준비](modules/00-setup/) | Docker Desktop·WSL2, 클러스터 띄우기, 웹 UI 둘러보기 | 2h |
| 1주 | [01 Hadoop 기본](modules/01-hadoop-basics/) | HDFS 블록·복제, YARN, MapReduce가 왜 필요했나 | 3h |
| 1주 | [02 Hive](modules/02-hive/) | 메타스토어, External/Managed, 파티션, 파일 포맷 | 3h |
| 1주 | [03 Spark 기초](modules/03-spark-basics/) | Driver/Executor, lazy, Job·Stage·Task, 셔플, Spark UI | 4h |
| 2주 | [04 Spark 튜닝](modules/04-spark-tuning/) | 셔플 파티션, Join 전략, 쏠림(skew), 작은 파일 | 4h |
| 2주 | [05 Iceberg](modules/05-iceberg/) | 테이블 포맷, 스냅샷·타임트래블, MERGE, compaction | 3h |
| 2주 | [06 Trino](modules/06-trino/) | MPP 구조, 커넥터, EXPLAIN ANALYZE, Spark와 언제 무엇을 | 3h |
| 2주 | [07 증분·백필](modules/07-incremental-backfill/) | 날짜 파티션 단위 멱등 적재, 백필, 적재 로그 | 3h |
| 2주 | [09 CDC (Debezium)](modules/09-cdc-debezium/) | Postgres → Debezium → Kafka → Spark 스트리밍 → Iceberg MERGE | 3h |
| 3주 | [08 캡스톤](modules/08-capstone/) | 커머스 이벤트 마트 파이프라인 + BigQuery 비교 + 회고 글 | 2주 |

공통 자료: [GCP ↔ Hadoop 용어 대응표](docs/glossary.md) · [면접 질문 모음](docs/interview-questions.md)

## 진도표

- [ ] 00 환경 준비
- [ ] 01 Hadoop 기본
- [ ] 02 Hive
- [ ] 03 Spark 기초
- [ ] 04 Spark 튜닝 (결과표 기록)
- [ ] 05 Iceberg
- [ ] 06 Trino
- [ ] 07 증분·백필
- [ ] 09 CDC (Debezium)
- [ ] 08 캡스톤: 파이프라인 완성
- [ ] 08 캡스톤: 데이터 1억 행 이상으로 실행, 튜닝 전후 표
- [ ] 08 캡스톤: BigQuery 비교, 회고 글

## 실습 환경 한눈에

```
                ┌──────────── Docker (내 PC) ─────────────────────────────┐
  CSV 생성기 →  │ HDFS (namenode, datanode)   ← 파일 저장 (GCS 역할)       │
                │ YARN (resourcemanager, nodemanager) ← 자원 관리          │
                │ Hive Metastore + Postgres   ← 테이블 정의 (BQ 데이터셋 목록) │
                │ HiveServer2 (beeline)       ← Hive SQL                  │
                │ Spark master + worker x2    ← 분산 처리 (dbt 변환 역할)  │
                │ Trino                       ← 대화형 MPP SQL (BQ 콘솔 역할) │
                │ Postgres → Debezium → Kafka ← CDC (Datastream·Pub/Sub 역할) │
                └─────────────────────────────────────────────────────────┘
```

| 서비스 | 버전 | 웹 UI |
|---|---|---|
| Hadoop (HDFS, YARN) | 3.4.1 | NameNode http://localhost:9870 · YARN http://localhost:8088 |
| Hive (Metastore, HiveServer2) | 3.1.3 | http://localhost:10002 |
| Spark (standalone) | 3.5.6 | Master http://localhost:8080 · 실행 중 앱 http://localhost:4040 · History http://localhost:18080 |
| Iceberg | 1.9.2 | (Spark·Trino 안에서 사용) |
| Trino | 476 | http://localhost:8081 |
| Kafka (KRaft) / Debezium | 3.9.1 / 2.7.3 | Kafka Connect REST http://localhost:8083 |

전부 띄우면 대기 상태에서 메모리 약 5.5GB, 잡 실행 중 7~9GB를 씁니다. 모듈별로 필요한 것만 켜는 방법은 [00 환경 준비](modules/00-setup/)에 있습니다.

## 데이터

`project/jobs/generate_events.py` 가 Kaggle [eCommerce behavior data (REES46)](https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store)와 같은 컬럼의 커머스 이벤트 로그를 원하는 행 수만큼 클러스터 안에서 만들어 줍니다. 다운로드가 필요 없고, 실습용으로 **인기 상품 쏠림(skew)** 과 **약 0.5% 중복 적재**를 일부러 넣었습니다.
캡스톤에서 원하면 Kaggle 실데이터(약 4억 행)로 바꿔 돌릴 수 있습니다.

## 폴더 구조

```
bigdata-lab/
├── README.md                ← 지금 이 문서 (로드맵, 진도표)
├── infra/                   ← docker-compose 와 각 서비스 설정
├── modules/                 ← 00~08 학습(README) + 실습(lab.md, 코드)
├── project/                 ← 캡스톤 코드 (jobs/, sql/), 데이터 생성기
├── docs/                    ← 용어 대응표, 면접 질문, (캡스톤 회고 글)
└── data/                    ← 로컬 데이터 (git 제외)
```
