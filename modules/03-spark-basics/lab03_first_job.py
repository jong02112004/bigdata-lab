"""
모듈 03 실습: 첫 Spark 잡.
실행: spark-submit /modules/03-spark-basics/lab03_first_job.py
실행하는 동안 http://localhost:4040 (Spark UI)을 열어 Jobs / Stages / SQL 탭을 보세요.
"""
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("lab03_first_job").getOrCreate()

# 1) 읽기: 아직 아무 일도 일어나지 않습니다 (lazy). 스키마 추론 대신 직접 지정.
schema = ("event_time STRING, event_type STRING, product_id BIGINT, category_id BIGINT, "
          "category_code STRING, brand STRING, price DOUBLE, user_id BIGINT, user_session STRING")
events = spark.read.option("header", True).schema(schema).csv("hdfs:///raw/events")
print(f"[1] 입력 파티션 수 = {events.rdd.getNumPartitions()}  (HDFS 블록/파일 크기에 따라 정해짐)")

# 2) 변환(transformation): 여전히 실행 안 됨. 계획만 쌓입니다.
daily = (events
         .where(F.col("event_type") == "purchase")
         .withColumn("dt", F.to_date(F.substring("event_time", 1, 10)))
         .groupBy("dt", "brand")
         .agg(F.count("*").alias("orders"), F.round(F.sum("price"), 2).alias("revenue")))

# 3) 실행 계획 보기: Exchange = 셔플(데이터가 네트워크로 이동하는 지점)
print("[3] 실행 계획 ↓  (Exchange 가 보이면 그곳이 셔플 = stage 경계)")
daily.explain(mode="formatted")

# 4) 액션(action): 여기서 비로소 잡이 실행됩니다.
t = time.time()
rows = daily.count()
print(f"[4] 결과 {rows}행, {time.time() - t:.1f}초. 셔플 후 파티션 수 = {daily.rdd.getNumPartitions()}")

# 5) 결과를 Parquet 으로 저장 (열 기반 + 압축). CSV 대비 크기를 NameNode UI에서 비교해 보세요.
daily.write.mode("overwrite").partitionBy("dt").parquet("hdfs:///lab03/daily_brand_sales")
print("[5] 저장 완료: hdfs:///lab03/daily_brand_sales")

input("Spark UI(http://localhost:4040)를 다 봤으면 Enter를 누르세요 (종료하면 UI도 닫힘) ") if __import__("sys").stdin.isatty() else None
spark.stop()
