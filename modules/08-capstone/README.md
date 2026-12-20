# 08. 캡스톤: 커머스 이벤트 마트 파이프라인 (2주)

모듈 00~07에서 익힌 것을 하나의 파이프라인으로 묶고, **숫자(데이터 규모, 처리 시간, 튜닝 전후, BigQuery 대비)** 를 남기는 프로젝트입니다. 끝나면 이 레포 README와 회고 글이 지원서·면접 자료가 됩니다.

## 만들 것

```
generate_events.py (또는 Kaggle 실데이터)
        │  CSV, 일 단위 폴더
        ▼
 HDFS landing/events/dt=...      Bronze: 원본 보존
        │  Spark 일 배치 (--date)
        ▼
 iceberg.silver.events           Silver: 타입 정리, 중복 제거, 일 파티션
        │  Spark SQL
        ▼
 iceberg.gold.*                  Gold: 분석 마트 (아래 3종)
        │
        ▼
 Trino 조회 / (선택) Superset 대시보드
```

### Gold 마트 3종 (요구사항)
1. **`gold.daily_brand_sales`**: 일 × 브랜드 × 카테고리별 구매 건수, 매출, 구매자 수
2. **`gold.daily_funnel`**: 일 × 브랜드별 view → cart → purchase 전환율 (세션 기준)
3. **`gold.user_sessions`**: 세션별 시작·종료 시각, 체류 시간, 본 상품 수, 구매 여부 (윈도 함수, 30분 무활동 시 세션 분리를 직접 구현해 보기)

### 품질 검사 (`ops.load_log` 확장)
- 원본 건수 vs Silver 건수 (중복 제거율)
- Gold 매출 합계 = Silver purchase 합계 (정합성)
- 전일 대비 건수 ±50% 이상이면 `warn`

## 2주 계획

| 날 | 할 일 | 완료 기준 |
|---|---|---|
| 1 | 설계: 테이블 스키마, 파티션 키, 마트 정의를 `docs/capstone-design.md` 에 쓰기 | 문서 1쪽 |
| 2 | Bronze → Silver 잡 (`project/jobs/bronze_to_silver.py`) | 하루치 멱등 실행 |
| 3 | Gold 마트 1, 2 (`project/sql/`) | Trino 조회 |
| 4 | Gold 마트 3 세션화 | 샘플 사용자 몇 명 손으로 검증 |
| 5 | 품질 검사, 백필 스크립트 | 30일 백필 + 로그 |
| 6~7 | **규모 키우기**: 1억 행 이상 생성 → 전체 백필 시간 측정 | 처리 시간 표 |
| 8~9 | **튜닝**: 가장 느린 단계 찾기 (Spark UI) → 모듈 04 기법 적용 → 전후 표 | 전후 표, Spark UI 캡처 |
| 10 | **BigQuery 비교**: 같은 데이터·같은 마트 SQL을 BigQuery 샌드박스에서 | 비교 표 |
| 11 | Trino 대화형 조회 시간 측정 (마트별 대표 쿼리 3개) | 표 |
| 12~13 | README 완성 (아키텍처 그림, 실행 방법, 숫자 표), 회고 글 `docs/retrospective.md` | |
| 14 | 예비일 | |

## 규모 키우기 가이드
- 로컬 PC에서 1억 행 (CSV 약 13GB)은 16GB 램 PC 기준 가능합니다. 디스크 여유 30GB 이상 확인.
- 생성: `generate_events.py --rows 100000000 --days 31`
- 그 이상(수억~수십억 행)을 해 보고 싶다면 선택 사항으로 **GCP Dataproc** 단기 클러스터를 쓸 수 있습니다. 새 개인 계정의 무료 체험 크레딧 범위 안에서, 작업이 끝나면 **클러스터를 바로 삭제**하세요. 같은 PySpark 코드가 그대로 돕니다(경로만 `gs://` 로).
- Kaggle 실데이터(REES46, 2019-10 ~ 2020-04, 약 4억 행)를 쓰려면 Kaggle 계정으로 내려받아 `data/` 에 넣고 `hdfs dfs -put` 하세요. 컬럼이 같아서 코드 수정 없이 돕니다.

## BigQuery 비교 방법
1. Silver를 Parquet로 내보내기: `spark.table("iceberg.silver.events").write.parquet("hdfs:///export/silver")` → `hdfs dfs -get` 으로 PC에 받기
2. BigQuery 샌드박스(카드 없이 무료, 저장 10GB·조회 월 1TB)에 업로드 → 같은 Gold SQL 실행
3. 비교 표

| 마트 | 데이터 | 로컬 Spark | 로컬 Trino | BigQuery (시간 / 스캔 바이트) |
|---|---|---|---|---|

**주의**: 로컬 PC 2코어 워커 2대와 BigQuery는 자원 규모가 전혀 다릅니다. "BigQuery보다 빠르다/느리다"가 아니라 **"각 엔진에서 무엇이 병목이었고, 어떤 설계 결정이 결과를 바꿨는가"** 를 쓰는 것이 목적입니다.

## 산출물 체크리스트
- [ ] `project/` 코드 전체, 처음부터 재현되는 실행 방법
- [ ] README: 아키텍처 그림, 데이터 규모, 처리 시간, 튜닝 전후 표, BigQuery 비교 표
- [ ] `docs/retrospective.md`: 가장 느렸던 지점과 원인, 고친 방법, 고치지 못한 것
- [ ] Spark UI 캡처 2~3장 (skew 전후 Task 분포 등)

## 이력서·면접에 쓸 때
- 이력서에는 **"개인 프로젝트"** 로 따로 적고 회사 경력과 섞지 않습니다.
- 예시 문장 형태 (숫자는 실제 결과로): "Hadoop(HDFS)·Spark·Iceberg·Trino 로컬 클러스터에서 커머스 이벤트 1억 행 일 배치 파이프라인 구축. 쏠림 조인을 AQE·salting으로 개선해 단계 처리 시간 __분 → __분."
- 면접에서는 회사에서 BigQuery·dbt로 한 마트 설계와 **같은 문제를 다른 엔진으로 풀며 달라진 점**을 연결해 말하는 것이 가장 강합니다.
