"""
모듈 04 실습: 튜닝 전/후를 직접 재 보기.
실행: spark-submit /modules/04-spark-tuning/lab04_tuning.py [실험번호...]
  1 셔플 파티션 수       2 Join 전략(broadcast vs sort-merge)
  3 데이터 쏠림(skew)    4 작은 파일 문제
인자 없이 실행하면 전부. 결과 표를 lab.md 기록란에 옮겨 적으세요.
데이터가 작으면 차이가 잘 안 보입니다. 2천만 행 이상을 권장합니다 (lab.md 참고).
"""
import sys
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("lab04_tuning").getOrCreate()
results = []

schema = ("event_time STRING, event_type STRING, product_id BIGINT, category_id BIGINT, "
          "category_code STRING, brand STRING, price DOUBLE, user_id BIGINT, user_session STRING")
# 매번 CSV 파싱하는 시간을 빼기 위해 한 번 Parquet 으로 바꿔 두고 씁니다.
spark.read.option("header", True).schema(schema).csv("hdfs:///raw/events") \
    .write.mode("overwrite").parquet("hdfs:///lab04/events")
events = spark.read.parquet("hdfs:///lab04/events")
products = events.select("product_id", "category_code").dropDuplicates(["product_id"])
products.write.mode("overwrite").parquet("hdfs:///lab04/products")
products = spark.read.parquet("hdfs:///lab04/products")


def run(name, df_fn, **conf):
    """conf 를 바꾼 상태로 df_fn() 결과를 끝까지 실행(noop 쓰기)하고 시간을 잽니다."""
    old = {k: spark.conf.get(k) for k in conf}
    for k, v in conf.items():
        spark.conf.set(k, v)
    spark.sparkContext.setJobDescription(name)
    t = time.time()
    df_fn().write.format("noop").mode("overwrite").save()
    sec = time.time() - t
    for k, v in old.items():
        spark.conf.set(k, v)
    results.append((name, sec))
    print(f"  {name:<55} {sec:6.1f}s")


def exp1():
    print("\n[실험 1] 셔플 파티션 수: groupBy 후 파티션이 너무 많거나 적으면?")
    q = lambda: events.groupBy("user_id").agg(F.count("*").alias("n"))
    run("1a shuffle.partitions=2000, AQE off", q,
        **{"spark.sql.shuffle.partitions": "2000", "spark.sql.adaptive.enabled": "false"})
    run("1b shuffle.partitions=2, AQE off", q,
        **{"spark.sql.shuffle.partitions": "2", "spark.sql.adaptive.enabled": "false"})
    run("1c shuffle.partitions=200, AQE on (자동 병합)", q,
        **{"spark.sql.shuffle.partitions": "200", "spark.sql.adaptive.enabled": "true"})


def exp2():
    print("\n[실험 2] Join 전략: 작은 테이블을 모든 executor 에 복사(broadcast) vs 양쪽 셔플(sort-merge)")
    facts = events.select("product_id", "price")
    q = lambda: facts.join(products, "product_id").groupBy("category_code").count()
    run("2a sort-merge join (broadcast 끔)", q,
        **{"spark.sql.autoBroadcastJoinThreshold": "-1", "spark.sql.adaptive.enabled": "false"})
    q2 = lambda: facts.join(F.broadcast(products), "product_id").groupBy("category_code").count()
    run("2b broadcast join (힌트)", q2, **{"spark.sql.adaptive.enabled": "false"})


def exp3():
    print("\n[실험 3] 쏠림(skew): 인기 상품에 이벤트가 몰린 상태로 상품 테이블과 join")
    print("  Spark UI > Stages 에서 join stage 의 task 시간 분포(Max vs Median)를 비교하세요.")
    facts = events.select("product_id", "user_id", "price")
    q = lambda: facts.join(products, "product_id").groupBy("category_code").agg(F.sum("price"))
    base = {"spark.sql.autoBroadcastJoinThreshold": "-1", "spark.sql.shuffle.partitions": "16"}
    run("3a skew 그대로 (AQE off)", q, **base, **{"spark.sql.adaptive.enabled": "false"})
    # 실습 데이터가 작아서 '쏠림' 판정 기준을 낮춰 AQE 가 동작하게 함 (기본 256MB)
    run("3b AQE skew join 자동 분할", q, **base,
        **{"spark.sql.adaptive.enabled": "true", "spark.sql.adaptive.skewJoin.enabled": "true",
           "spark.sql.adaptive.coalescePartitions.enabled": "false",
           "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes": "1MB",
           "spark.sql.adaptive.advisoryPartitionSizeInBytes": "1MB"})
    salt = 16
    facts_s = facts.withColumn("salt", (F.rand(7) * salt).cast("int"))
    products_s = products.withColumn("salt", F.explode(F.array(*[F.lit(i) for i in range(salt)])))
    q3 = lambda: facts_s.join(products_s, ["product_id", "salt"]).groupBy("category_code").agg(F.sum("price"))
    run(f"3c salting (키에 0~{salt - 1} 덧붙여 분산, AQE off)", q3, **base,
        **{"spark.sql.adaptive.enabled": "false"})


def exp4():
    print("\n[실험 4] 작은 파일 문제: 같은 데이터를 파일 2000개 vs 8개로 저장 후 읽기")
    events.repartition(2000).write.mode("overwrite").parquet("hdfs:///lab04/small_files")
    events.repartition(8).write.mode("overwrite").parquet("hdfs:///lab04/right_files")
    run("4a 파일 2000개 읽어 집계", lambda: spark.read.parquet("hdfs:///lab04/small_files").groupBy("brand").count())
    run("4b 파일 8개 읽어 집계", lambda: spark.read.parquet("hdfs:///lab04/right_files").groupBy("brand").count())


exps = {"1": exp1, "2": exp2, "3": exp3, "4": exp4}
for k in (sys.argv[1:] or exps):
    exps[k]()

print("\n===== 결과 요약 (lab.md 기록표에 옮겨 적기) =====")
for name, sec in results:
    print(f"| {name} | {sec:.1f}s |")
spark.stop()
