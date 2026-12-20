-- 모듈 05 실습: Iceberg 테이블 다루기 (spark-sql 로 실행)
-- 실행: spark-sql -f /modules/05-iceberg/lab05_iceberg.sql
-- 한 번에 돌리기보다, spark-sql 을 열고 블록별로 붙여 넣으며 결과를 보는 걸 권장합니다.

-- [0] 원본 CSV를 가리키는 임시 뷰
CREATE OR REPLACE TEMPORARY VIEW raw_events (
  event_time STRING, event_type STRING, product_id BIGINT, category_id BIGINT, category_code STRING,
  brand STRING, price DOUBLE, user_id BIGINT, user_session STRING)
USING csv OPTIONS (path 'hdfs:///raw/events', header 'true');

-- [1] 날짜(일) 단위 hidden partitioning 테이블 만들기
--     Hive 테이블과 달리 dt 같은 파티션 컬럼을 따로 만들지 않아도 event_ts 로 걸러지면 알아서 파티션을 고릅니다.
CREATE DATABASE IF NOT EXISTS iceberg.lab05;
DROP TABLE IF EXISTS iceberg.lab05.events;
CREATE TABLE iceberg.lab05.events (
  event_ts     TIMESTAMP,
  event_type   STRING,
  product_id   BIGINT,
  brand        STRING,
  price        DOUBLE,
  user_id      BIGINT,
  user_session STRING)
USING iceberg
PARTITIONED BY (days(event_ts))
-- 'none' = 쓰기 전에 파티션별로 모으지 않음 -> 작은 파일이 생기기 쉬움 ([7] 실습용. 기본값은 hash)
TBLPROPERTIES ('write.distribution-mode' = 'none');

-- [2] 11/1~11/3 만 먼저 적재 (스냅샷 1)
--     REPARTITION(50) 힌트로 일부러 작은 파일을 많이 만듭니다 ([7] compaction 실습용)
INSERT INTO iceberg.lab05.events
SELECT /*+ REPARTITION(50) */ to_timestamp(replace(event_time, ' UTC', '')), event_type, product_id, brand, price, user_id, user_session
FROM raw_events WHERE event_time < '2026-11-04';

-- [3] 메타데이터 테이블: 스냅샷, 파일, 파티션
SELECT snapshot_id, operation, summary['added-records'] AS added FROM iceberg.lab05.events.snapshots;
SELECT partition, record_count, file_count FROM iceberg.lab05.events.partitions ORDER BY partition;

-- [4] 중복 제거 MERGE: 같은 이벤트가 다시 들어와도 한 번만 남기기 (멱등 적재의 핵심)
--     11/3~11/4 를 다시 넣는데, 11/3 은 이미 있으니 "없는 것만" 추가됩니다.
MERGE INTO iceberg.lab05.events t
USING (
  SELECT DISTINCT to_timestamp(replace(event_time, ' UTC', '')) AS event_ts, event_type, product_id, brand, price, user_id, user_session
  FROM raw_events WHERE event_time >= '2026-11-03' AND event_time < '2026-11-05'
) s
ON  t.event_ts = s.event_ts AND t.user_id = s.user_id AND t.product_id = s.product_id
AND t.event_type = s.event_type AND t.user_session = s.user_session
WHEN NOT MATCHED THEN INSERT *;

SELECT snapshot_id, operation, summary['added-records'] AS added FROM iceberg.lab05.events.snapshots;

-- [5] 타임 트래블: MERGE 이전 스냅샷 기준으로 조회 (잘못 적재했을 때 비교·복구에 씀)
--     아래 숫자는 [3]에서 본 첫 snapshot_id 로 바꿔서 실행하세요.
-- SELECT count(*) FROM iceberg.lab05.events VERSION AS OF <첫_snapshot_id>;
SELECT count(*) AS now_cnt FROM iceberg.lab05.events;

-- [6] 스키마 변경: 컬럼 추가는 기존 파일을 다시 쓰지 않습니다 (메타데이터만 변경)
ALTER TABLE iceberg.lab05.events ADD COLUMN channel STRING;
DESCRIBE iceberg.lab05.events;

-- [7] 작은 파일 합치기(compaction): 파일 수 전후 비교
SELECT count(*) AS files_before FROM iceberg.lab05.events.files;
CALL iceberg.system.rewrite_data_files(table => 'lab05.events', options => map('min-input-files', '2'));
SELECT count(*) AS files_after FROM iceberg.lab05.events.files;

-- [8] 오래된 스냅샷 정리 (운영에서 저장 공간 관리)
CALL iceberg.system.expire_snapshots(table => 'lab05.events', retain_last => 2);
SELECT snapshot_id, operation FROM iceberg.lab05.events.snapshots;
