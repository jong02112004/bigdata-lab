# 02. Hive: 파일 위에 테이블을 씌우기

## 한 줄 요약
HDFS에는 "파일"만 있습니다. **Hive는 그 파일 묶음에 "테이블" 이름과 스키마를 붙여서 SQL로 조회하게 해 줍니다.** 그 테이블 정의를 모아 두는 곳이 **Hive Metastore** 이고, 지금은 Hive SQL보다 **메타스토어가 더 중요**합니다. Spark, Trino, Impala 모두 이 메타스토어를 공용 테이블 목록으로 쓰기 때문입니다.

## 이미 아는 것과 연결하기

| Hive | BigQuery |
|---|---|
| Metastore (테이블 이름·스키마·위치·파티션 목록) | 데이터셋/테이블 메타데이터 |
| External table (`LOCATION` 의 파일을 가리키기만) | GCS 외부 테이블 |
| Managed table (Hive가 파일까지 관리) | 일반 BigQuery 테이블 |
| `PARTITIONED BY (dt)` → 폴더 `dt=2026-11-01/` | 파티션 테이블 (`_PARTITIONTIME`) |
| 파티션 프루닝 | 파티션 필터로 스캔 바이트 줄이기 |
| HiveServer2 + beeline | BigQuery 콘솔·bq CLI |

## 핵심 개념

- **Schema-on-read**: 데이터를 넣을 때 검사하지 않고, 읽을 때 스키마를 적용합니다. 그래서 CSV 컬럼 순서가 틀려도 에러 없이 이상한 값이 나옵니다. (BigQuery 적재는 schema-on-write)
- **External vs Managed**: External은 `DROP TABLE` 해도 파일이 남습니다. 원본 보존(Bronze)에 씁니다. Managed는 파일까지 지워집니다.
- **파티션 = 폴더**: `dt=2026-11-01/` 처럼 폴더로 나뉩니다. `WHERE dt = '...'` 로 걸면 그 폴더만 읽습니다(프루닝). **파티션 컬럼에 함수를 씌우면 프루닝이 깨집니다** (실습에서 확인).
- **파티션을 너무 잘게 나누면** (예: 시간 + user_id) 작은 파일·폴더가 폭발해 메타스토어와 NameNode가 느려집니다. 보통 날짜(일) 단위.
- **파일 포맷**: TEXT/CSV(행 기반, 압축 약함) vs **Parquet/ORC**(열 기반, 압축·통계 포함). 필요한 컬럼만 읽고, min/max 통계로 블록을 건너뜁니다. BigQuery가 내부적으로 열 기반인 것과 같은 이유.
- **Hive의 실행 엔진**: Hive SQL은 내부에서 MapReduce → Tez → (Spark)로 바뀌어 왔습니다. 대화형 조회는 지금 대부분 Trino·Impala가 맡고, Hive는 **메타스토어 + 대용량 배치 SQL** 로 남아 있는 경우가 많습니다.

## 읽을 자료
- Hive 테이블 DDL (CREATE TABLE, PARTITIONED BY, EXTERNAL): https://cwiki.apache.org/confluence/display/Hive/LanguageManual+DDL
- Parquet 개요 (Concepts 페이지): https://parquet.apache.org/docs/concepts/

## 자기점검 질문
1. Hive Metastore에는 무엇이 저장되고, 실제 데이터는 어디에 있나요?
2. External 테이블과 Managed 테이블은 언제 각각 쓰나요?
3. `WHERE substr(event_time,1,10) = '2026-11-02'` 가 `WHERE dt = '2026-11-02'` 보다 느린 이유는?
4. 파티션 컬럼을 고르는 기준은? 너무 잘게 나누면 생기는 문제는?
5. Parquet이 CSV보다 분석 쿼리에 유리한 이유 두 가지는?

→ 실습: [lab.md](lab.md)
