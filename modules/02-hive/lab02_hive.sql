-- 모듈 02 실습: Hive 테이블 (beeline 으로 실행)
-- 실행: beeline -u jdbc:hive2://localhost:10000 -f /modules/02-hive/lab02_hive.sql
-- 처음엔 beeline 을 열고 한 블록씩 붙여 넣으며 결과를 보세요.

-- [1] External 테이블: HDFS 에 이미 있는 CSV 파일 위에 "테이블 정의만" 씌웁니다.
--     DROP 해도 파일은 남습니다. (Bronze = 원본 보존)
CREATE DATABASE IF NOT EXISTS bronze;
DROP TABLE IF EXISTS bronze.events_raw;
CREATE EXTERNAL TABLE bronze.events_raw (
  event_time STRING, event_type STRING, product_id BIGINT, category_id BIGINT,
  category_code STRING, brand STRING, price DOUBLE, user_id BIGINT, user_session STRING)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION 'hdfs://namenode:8020/raw/events'
TBLPROPERTIES ('skip.header.line.count' = '1');

SELECT * FROM bronze.events_raw LIMIT 5;
SELECT event_type, count(*) FROM bronze.events_raw GROUP BY event_type;

-- [2] 테이블 정의가 어디에 저장됐는지 보기: Location, Table Type, SerDe
DESCRIBE FORMATTED bronze.events_raw;

-- [3] Managed + 파티션 + Parquet 테이블로 변환 (Silver)
--     dt 로 폴더가 나뉘어 저장됩니다: /user/hive/warehouse/silver.db/events_pq/dt=2026-11-01/...
SET hive.exec.dynamic.partition.mode=nonstrict;
CREATE DATABASE IF NOT EXISTS silver;
DROP TABLE IF EXISTS silver.events_pq;
CREATE TABLE silver.events_pq (
  event_time STRING, event_type STRING, product_id BIGINT, brand STRING, price DOUBLE, user_id BIGINT)
PARTITIONED BY (dt STRING)
STORED AS PARQUET;

INSERT OVERWRITE TABLE silver.events_pq PARTITION (dt)
SELECT event_time, event_type, product_id, brand, price, user_id, substr(event_time, 1, 10) AS dt
FROM bronze.events_raw
WHERE event_time < '2026-11-04';

SHOW PARTITIONS silver.events_pq;

-- [4] 파티션 프루닝: input_partitions 에 몇 개 파티션이 나오는지 비교
--     (count(*) 는 Hive 가 통계만 보고 답할 수 있어 sum(price) 로 비교합니다)
EXPLAIN DEPENDENCY SELECT sum(price) FROM silver.events_pq WHERE dt = '2026-11-02';
EXPLAIN DEPENDENCY SELECT sum(price) FROM silver.events_pq WHERE substr(event_time, 1, 10) = '2026-11-02';

-- [5] 특정 날짜만 다시 적재 (재처리의 기본 단위 = 파티션)
INSERT OVERWRITE TABLE silver.events_pq PARTITION (dt = '2026-11-02')
SELECT event_time, event_type, product_id, brand, price, user_id
FROM bronze.events_raw
WHERE substr(event_time, 1, 10) = '2026-11-02';

SELECT dt, count(*) FROM silver.events_pq GROUP BY dt ORDER BY dt;
