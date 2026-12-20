"""
모듈 09 실습: Debezium CDC 이벤트(Kafka) -> Spark Structured Streaming -> Iceberg

흐름
  shop.public.orders (Kafka 토픽, Debezium JSON)
    -> 1) iceberg.cdc.orders_changelog : 모든 변경 이벤트를 그대로 append (Bronze, 감사·재처리용)
    -> 2) iceberg.cdc.orders           : 원천 테이블과 같은 "현재 상태" 를 MERGE 로 유지 (Silver)

실행 (Ctrl+C 로 종료, 다시 실행하면 체크포인트부터 이어서 읽음)
  spark-submit /modules/09-cdc-debezium/lab09_cdc_to_iceberg.py
옵션
  --once        지금까지 쌓인 이벤트만 처리하고 종료 (availableNow)
  --reset       체크포인트와 테이블을 지우고 처음부터
"""
import argparse
import subprocess

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

p = argparse.ArgumentParser()
p.add_argument("--once", action="store_true")
p.add_argument("--reset", action="store_true")
a = p.parse_args()

CHECKPOINT = "hdfs://namenode:8020/checkpoints/lab09_orders"
spark = SparkSession.builder.appName("lab09_cdc_to_iceberg").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

if a.reset:
    spark.sql("DROP TABLE IF EXISTS iceberg.cdc.orders PURGE")
    spark.sql("DROP TABLE IF EXISTS iceberg.cdc.orders_changelog PURGE")
    jvm = spark._jvm
    path = jvm.org.apache.hadoop.fs.Path(CHECKPOINT)
    path.getFileSystem(spark._jsc.hadoopConfiguration()).delete(path, True)
    print("reset: 체크포인트와 테이블 삭제")

spark.sql("CREATE DATABASE IF NOT EXISTS iceberg.cdc")
spark.sql("""
CREATE TABLE IF NOT EXISTS iceberg.cdc.orders_changelog (
  op STRING, order_id BIGINT, before_status STRING, after_status STRING, amount INT,
  lsn BIGINT, source_ts TIMESTAMP, kafka_partition INT, kafka_offset BIGINT, ingested_at TIMESTAMP)
USING iceberg""")
spark.sql("""
CREATE TABLE IF NOT EXISTS iceberg.cdc.orders (
  order_id BIGINT, user_id BIGINT, product_id BIGINT, amount INT, status STRING,
  updated_at TIMESTAMP, _lsn BIGINT)
USING iceberg""")

# Debezium 이벤트 모양: {"before": {...}, "after": {...}, "op": "c|u|d|r", "source": {"lsn": ..., ...}}
ROW = "STRUCT<order_id:BIGINT, user_id:BIGINT, product_id:BIGINT, amount:INT, status:STRING, updated_at:BIGINT>"
schema = f"before {ROW}, after {ROW}, op STRING, ts_ms BIGINT, source STRUCT<lsn:BIGINT, ts_ms:BIGINT, snapshot:STRING>"

raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:9092")
       .option("subscribe", "shop.public.orders")
       .option("startingOffsets", "earliest")
       .load())

# 삭제 이벤트 뒤에 Debezium 이 보내는 tombstone(value=null) 은 버립니다.
events = (raw.where(F.col("value").isNotNull())
          .select(F.from_json(F.col("value").cast("string"), schema).alias("e"),
                  F.col("partition").alias("kafka_partition"), F.col("offset").alias("kafka_offset"))
          .select("e.*", "kafka_partition", "kafka_offset"))


def upsert(batch, batch_id):
    batch = batch.persist()
    n = batch.count()
    if n == 0:
        batch.unpersist()
        return

    # 1) Bronze: 변경 이력 그대로
    (batch.select("op",
                  F.coalesce("after.order_id", "before.order_id").alias("order_id"),
                  F.col("before.status").alias("before_status"),
                  F.col("after.status").alias("after_status"),
                  F.coalesce("after.amount", "before.amount").alias("amount"),
                  F.col("source.lsn").alias("lsn"),
                  (F.col("source.ts_ms") / 1000).cast("timestamp").alias("source_ts"),
                  "kafka_partition", "kafka_offset",
                  F.current_timestamp().alias("ingested_at"))
     .writeTo("iceberg.cdc.orders_changelog").append())

    # 2) 같은 order_id 가 한 배치에 여러 번 바뀌었으면 마지막(LSN 최대) 변경만 남김
    w = Window.partitionBy("order_id").orderBy(F.col("_lsn").desc())
    latest = (batch.select(F.coalesce("after.order_id", "before.order_id").alias("k"), "op",
                           F.col("after.user_id").alias("user_id"),
                           F.col("after.product_id").alias("product_id"),
                           F.col("after.amount").alias("amount"),
                           F.col("after.status").alias("status"),
                           (F.col("after.updated_at") / 1000).cast("timestamp").alias("updated_at"),
                           F.col("source.lsn").alias("_lsn"))
              .withColumnRenamed("k", "order_id")
              .withColumn("rn", F.row_number().over(w)).where("rn = 1").drop("rn"))
    latest.createOrReplaceTempView("cdc_batch")

    # 3) Silver: 현재 상태 반영. 늦게 온 옛 이벤트가 최신 값을 덮지 않도록 LSN 비교
    batch.sparkSession.sql("""
      MERGE INTO iceberg.cdc.orders t
      USING cdc_batch s
      ON t.order_id = s.order_id
      WHEN MATCHED AND s.op = 'd' THEN DELETE
      WHEN MATCHED AND s._lsn >= t._lsn THEN UPDATE SET
        user_id = s.user_id, product_id = s.product_id, amount = s.amount,
        status = s.status, updated_at = s.updated_at, _lsn = s._lsn
      WHEN NOT MATCHED AND s.op != 'd' THEN INSERT
        (order_id, user_id, product_id, amount, status, updated_at, _lsn)
        VALUES (s.order_id, s.user_id, s.product_id, s.amount, s.status, s.updated_at, s._lsn)
    """)
    ops = {r["op"]: r["count"] for r in batch.groupBy("op").count().collect()}
    print(f"[batch {batch_id}] events={n} ops={ops}", flush=True)
    batch.unpersist()


q = (events.writeStream
     .foreachBatch(upsert)
     .option("checkpointLocation", CHECKPOINT))
q = q.trigger(availableNow=True) if a.once else q.trigger(processingTime="10 seconds")
q.start().awaitTermination()
