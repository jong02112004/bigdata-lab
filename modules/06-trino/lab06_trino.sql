-- 모듈 06 실습: Trino 로 같은 테이블 조회하기
-- 실행: trino  (컨테이너 안에서 대화형 셸) 후 블록별로 붙여 넣기
--   또는 trino -f /modules/06-trino/lab06_trino.sql

-- [1] Trino 는 저장소를 "카탈로그"로 붙입니다. 같은 Hive 메타스토어를 두 가지 커넥터로 보고 있어요.
SHOW CATALOGS;
SHOW SCHEMAS FROM hive;
SHOW SCHEMAS FROM iceberg;

-- [2] 모듈 02 에서 Hive 로 만든 파티션 테이블을 Trino 로 조회
SELECT dt, event_type, count(*) AS cnt
FROM hive.silver.events_pq
GROUP BY 1, 2 ORDER BY 1, 2;

-- [3] 파티션 프루닝 확인: 아래 두 쿼리의 EXPLAIN ANALYZE 에서 "Input: N rows" 를 비교
EXPLAIN ANALYZE SELECT count(*) FROM hive.silver.events_pq WHERE dt = '2026-11-02';
EXPLAIN ANALYZE SELECT count(*) FROM hive.silver.events_pq WHERE substr(event_time, 1, 10) = '2026-11-02';

-- [4] 모듈 05 의 Iceberg 테이블 조회 + Iceberg 메타데이터 테이블 (Trino 문법: "테이블$snapshots")
SELECT date(event_ts) AS dt, count(*) FROM iceberg.lab05.events GROUP BY 1 ORDER BY 1;
SELECT snapshot_id, operation, committed_at FROM iceberg.lab05."events$snapshots";

-- [5] 서로 다른 카탈로그끼리 조인 (Trino 의 강점: federated query)
SELECT h.dt, h.cnt AS hive_cnt, i.cnt AS iceberg_cnt
FROM (SELECT dt, count(*) cnt FROM hive.silver.events_pq GROUP BY dt) h
JOIN (SELECT cast(date(event_ts) AS varchar) dt, count(*) cnt FROM iceberg.lab05.events GROUP BY 1) i
  ON h.dt = i.dt
ORDER BY 1;

-- [6] 근사 집계: 정확한 count(DISTINCT) 대신 HyperLogLog 기반 approx_distinct (대용량에서 자주 씀)
SELECT count(DISTINCT user_id) AS exact, approx_distinct(user_id) AS approx
FROM iceberg.lab05.events;
