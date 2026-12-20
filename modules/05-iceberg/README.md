# 05. Iceberg: "폴더 = 테이블"의 한계를 넘는 테이블 포맷

## 왜 필요한가
Hive 테이블은 "이 폴더 안의 파일 전부 = 테이블" 입니다. 그래서
- 파일을 쓰는 도중에 누가 읽으면 반쯤 쓴 데이터가 보이고 (트랜잭션 없음)
- 행 단위 수정·삭제(UPDATE/DELETE/MERGE)가 어렵고
- 파티션이 수만 개면 폴더 목록을 읽는 것만으로 느려지고
- 파티션 방식을 바꾸려면 테이블을 통째로 다시 써야 합니다.

**Apache Iceberg** 는 "어떤 파일들이 이 테이블의 현재 버전인가"를 **메타데이터 파일(스냅샷)** 로 관리해 이 문제를 풉니다. 같은 계열로 Delta Lake, Hudi가 있습니다. 최근 대형 서비스의 데이터 레이크가 Hive 테이블에서 Iceberg로 옮겨 가는 추세라 우대사항에 자주 나옵니다.

## 핵심 개념
- **스냅샷**: 쓰기(INSERT/MERGE/DELETE)마다 새 스냅샷. 커밋은 원자적이라 읽는 쪽은 항상 완성된 버전만 봅니다.
- **타임 트래블**: `VERSION AS OF <snapshot_id>` 로 과거 시점 조회 → 잘못 적재했을 때 비교·롤백. BigQuery의 `FOR SYSTEM_TIME AS OF` 와 같은 개념.
- **Hidden partitioning**: `PARTITIONED BY (days(event_ts))` 처럼 변환식으로 정의. 쿼리는 `event_ts` 로 걸기만 하면 자동으로 프루닝. Hive처럼 dt 컬럼을 따로 만들고 꼭 같이 걸어야 하는 실수가 사라짐. BigQuery의 `PARTITION BY DATE(ts)` 와 같은 느낌.
- **스키마·파티션 진화**: 컬럼 추가·이름 변경, 파티션 방식 변경을 기존 파일 재작성 없이.
- **MERGE INTO**: dbt의 incremental `merge` 전략과 같은 일. 늦게 들어온 데이터, 중복 제거, 상태 변경 반영.
- **유지보수**: 작은 파일 합치기(`rewrite_data_files`), 오래된 스냅샷 정리(`expire_snapshots`), 고아 파일 정리. 운영에서 주기적으로 돌립니다.
- **Copy-on-Write vs Merge-on-Read**: 수정 시 파일을 바로 다시 쓰느냐(읽기 빠름), 삭제 표시만 남기고 읽을 때 합치느냐(쓰기 빠름).

## 이 레포의 구성
Iceberg 테이블도 **같은 Hive Metastore** 에 등록됩니다. Spark에서는 `iceberg.<db>.<table>`, Trino에서는 `iceberg.<db>.<table>` 로 접근합니다. (설정: `infra/spark/spark-defaults.conf`, `infra/trino/catalog/iceberg.properties`)

## 읽을 자료
- Iceberg 소개와 Spark 빠른 시작: https://iceberg.apache.org/docs/latest/ (Introduction), https://iceberg.apache.org/spark-quickstart/
- Spark에서 쓰기·MERGE: https://iceberg.apache.org/docs/latest/spark-writes/
- 유지보수 프로시저: https://iceberg.apache.org/docs/latest/spark-procedures/

## 자기점검 질문
1. Hive 테이블과 Iceberg 테이블의 가장 큰 차이는? ("파일 목록을 누가 관리하나")
2. 스냅샷과 타임 트래블은 운영에서 어떤 상황에 쓰나요?
3. Hidden partitioning이 Hive 파티션보다 나은 점은?
4. 증분 적재를 Iceberg MERGE로 할 때와 파티션 덮어쓰기로 할 때의 장단점은?
5. 작은 파일과 오래된 스냅샷은 왜 생기고, 어떻게 관리하나요?

→ 실습: [lab.md](lab.md)
