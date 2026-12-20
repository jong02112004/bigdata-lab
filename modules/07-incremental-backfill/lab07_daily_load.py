"""
모듈 07 실습: 하루치만 처리하는 증분 잡. 몇 번을 다시 돌려도 결과가 같아야 합니다(멱등).
실행: spark-submit /modules/07-incremental-backfill/lab07_daily_load.py --date 2026-11-05

처리 순서
  1) landing/events/dt=<date> 하루치 CSV 읽기 (Bronze)
  2) 타입 변환 + 중복 제거 -> iceberg.silver.events 의 해당 날짜 파티션만 덮어쓰기
  3) 그 날짜의 퍼널 지표 -> iceberg.gold.daily_funnel 해당 날짜만 덮어쓰기
  4) 적재 로그(iceberg.ops.load_log)에 건수 기록 -> 원본/중복/적재 건수로 품질 확인
"""
import argparse
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

p = argparse.ArgumentParser()
p.add_argument("--date", required=True)
a = p.parse_args()

spark = (SparkSession.builder.appName(f"daily_load_{a.date}")
         # overwritePartitions 가 "들어온 데이터가 있는 파티션만" 덮어쓰게 하는 설정
         .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
         .getOrCreate())

for db in ["silver", "gold", "ops"]:
    spark.sql(f"CREATE DATABASE IF NOT EXISTS iceberg.{db}")

spark.sql("""
CREATE TABLE IF NOT EXISTS iceberg.silver.events (
  event_ts TIMESTAMP, event_type STRING, product_id BIGINT, category_code STRING,
  brand STRING, price DOUBLE, user_id BIGINT, user_session STRING, dt DATE)
USING iceberg PARTITIONED BY (dt)""")
spark.sql("""
CREATE TABLE IF NOT EXISTS iceberg.gold.daily_funnel (
  dt DATE, brand STRING, views BIGINT, carts BIGINT, purchases BIGINT,
  revenue DOUBLE, view_to_purchase DOUBLE)
USING iceberg PARTITIONED BY (dt)""")
spark.sql("""
CREATE TABLE IF NOT EXISTS iceberg.ops.load_log (
  run_at TIMESTAMP, dt DATE, raw_rows BIGINT, dedup_rows BIGINT, duplicates BIGINT, status STRING)
USING iceberg""")

# 1) Bronze: 하루치만 읽기
raw = spark.read.option("header", True).csv(f"hdfs:///landing/events/dt={a.date}")
raw_rows = raw.count()

# 2) Silver: 타입 변환 + 완전 중복 제거
silver = (raw
          .select(F.to_timestamp(F.regexp_replace("event_time", " UTC", "")).alias("event_ts"),
                  "event_type",
                  F.col("product_id").cast("bigint"),
                  "category_code", "brand",
                  F.col("price").cast("double"),
                  F.col("user_id").cast("bigint"),
                  "user_session")
          .dropDuplicates()
          .withColumn("dt", F.to_date(F.lit(a.date))))
silver.writeTo("iceberg.silver.events").overwritePartitions()
dedup_rows = spark.table("iceberg.silver.events").where(F.col("dt") == a.date).count()

# 3) Gold: 브랜드별 퍼널
gold = (spark.table("iceberg.silver.events").where(F.col("dt") == a.date)
        .groupBy("dt", "brand")
        .agg(F.sum(F.when(F.col("event_type") == "view", 1).otherwise(0)).alias("views"),
             F.sum(F.when(F.col("event_type") == "cart", 1).otherwise(0)).alias("carts"),
             F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("purchases"),
             F.round(F.sum(F.when(F.col("event_type") == "purchase", F.col("price")).otherwise(0)), 2).alias("revenue"))
        .withColumn("view_to_purchase", F.round(F.col("purchases") / F.col("views"), 4)))
gold.writeTo("iceberg.gold.daily_funnel").overwritePartitions()

# 4) 적재 로그
status = "ok" if raw_rows > 0 and dedup_rows > 0 else "zero"
log = spark.createDataFrame(
    [(datetime.now(timezone.utc).replace(tzinfo=None), datetime.strptime(a.date, "%Y-%m-%d").date(),
      raw_rows, dedup_rows, raw_rows - dedup_rows, status)],
    "run_at TIMESTAMP, dt DATE, raw_rows BIGINT, dedup_rows BIGINT, duplicates BIGINT, status STRING")
log.writeTo("iceberg.ops.load_log").append()

print(f"[{a.date}] raw={raw_rows:,} silver={dedup_rows:,} dup={raw_rows - dedup_rows:,} status={status}")
spark.stop()
