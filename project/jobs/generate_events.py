"""
커머스 이벤트 로그 생성기 (Kaggle REES46 eCommerce 데이터와 같은 컬럼).

Kaggle 다운로드 없이도 원하는 크기의 데이터를 클러스터 안에서 바로 만들 수 있습니다.
일부러 "현실적인 문제"를 넣었습니다.
  - 인기 상품 쏠림(skew): 상위 소수 상품에 이벤트가 몰림  -> 모듈 04 실습
  - 같은 이벤트 중복 적재 약 0.5%                         -> 프로젝트 품질 검사
  - 이벤트 비율 view 90% / cart 7% / purchase 3%           -> 퍼널 마트

사용 예:
  spark-submit /project/jobs/generate_events.py --rows 10000000 --days 31 --out hdfs:///raw/events
"""
import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BRANDS = ["samsung", "apple", "xiaomi", "huawei", "lg", "sony", "nike", "adidas", "lenovo", "acer",
          "dyson", "philips", "bosch", "casio", "puma", "canon", "asus", "hp", "oppo", "dell"]
CATEGORIES = ["electronics.smartphone", "electronics.audio.headphone", "computers.notebook",
              "appliances.kitchen.refrigerators", "apparel.shoes", "apparel.shirt",
              "furniture.living_room.sofa", "beauty.skin_care", "sport.bicycle", "kids.toys"]


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--rows", type=int, default=1_000_000)
    p.add_argument("--days", type=int, default=31)
    p.add_argument("--start", default="2026-11-01")
    p.add_argument("--products", type=int, default=200_000)
    p.add_argument("--users", type=int, default=2_000_000)
    p.add_argument("--files", type=int, default=0, help="출력 파일 수 (0이면 자동)")
    p.add_argument("--out", default="hdfs:///raw/events")
    a = p.parse_args()

    spark = SparkSession.builder.appName("generate_events").getOrCreate()

    files = a.files or max(4, a.rows // 2_000_000)
    df = spark.range(0, a.rows, numPartitions=files)

    brands = F.array(*[F.lit(b) for b in BRANDS])
    cats = F.array(*[F.lit(c) for c in CATEGORIES])

    # skew: rand()^6 은 0 근처에 몰림 -> 작은 product_id 에 이벤트가 집중
    product_id = (F.pow(F.rand(seed=1), 6) * a.products).cast("long") + 1_000_000
    # 난수는 컬럼으로 한 번만 만들어 두고 비교합니다 (같은 식을 여러 번 쓰면 값이 달라질 수 있음)
    event_type = (F.when(F.col("_r") < 0.90, "view")
                  .when(F.col("_r") < 0.97, "cart")
                  .otherwise("purchase"))
    seconds = (F.rand(seed=3) * a.days * 86400).cast("long")
    user_id = (F.rand(seed=4) * a.users).cast("long") + 500_000_000

    events = (df
              .withColumn("_r", F.rand(seed=2))
              .withColumn("product_id", product_id)
              .withColumn("event_time",
                          F.from_unixtime(F.unix_timestamp(F.lit(a.start + " 00:00:00")) + seconds,
                                          "yyyy-MM-dd HH:mm:ss 'UTC'"))
              .withColumn("event_type", event_type)
              .withColumn("category_id", (F.col("product_id") % 1000) + 2_053_013_550_000_000_000)
              .withColumn("category_code", F.element_at(cats, (F.col("product_id") % len(CATEGORIES) + 1).cast("int")))
              .withColumn("brand", F.element_at(brands, (F.col("product_id") % len(BRANDS) + 1).cast("int")))
              .withColumn("price", F.round((F.col("product_id") % 997) * 1.37 + 9.99, 2))
              .withColumn("user_id", user_id)
              .withColumn("user_session", F.sha2(F.concat_ws("-", F.col("user_id"), (F.col("id") % 37)), 256).substr(1, 36)))

    # 약 0.5% 중복 적재 재현
    dups = events.sample(fraction=0.005, seed=5)
    out = (events.unionByName(dups)
           .select("event_time", "event_type", "product_id", "category_id", "category_code",
                   "brand", "price", "user_id", "user_session"))

    out.write.mode("overwrite").option("header", True).csv(a.out)
    print(f"done: ~{a.rows:,} rows (+0.5% dup) -> {a.out}")
    spark.stop()


if __name__ == "__main__":
    main()
