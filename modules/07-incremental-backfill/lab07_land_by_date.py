"""
모듈 07 준비: 원본을 "하루에 한 폴더씩 떨어지는" 랜딩 구조로 바꿉니다.
실제 수집 시스템이 매일 dt=YYYY-MM-DD 폴더에 파일을 떨어뜨리는 상황을 흉내 냅니다.
실행: spark-submit /modules/07-incremental-backfill/lab07_land_by_date.py
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("lab07_land_by_date").getOrCreate()
(spark.read.option("header", True).csv("hdfs:///raw/events")
 .withColumn("dt", F.substring("event_time", 1, 10))
 .write.mode("overwrite").partitionBy("dt").option("header", True)
 .csv("hdfs:///landing/events"))
print("done: hdfs:///landing/events/dt=YYYY-MM-DD/")
spark.stop()
