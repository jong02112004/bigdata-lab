"""
캡스톤: Bronze(HDFS landing CSV) -> Silver(iceberg.silver.events)
모듈 07 의 lab07_daily_load.py 를 바탕으로 직접 작성해 보세요.

TODO
  [ ] --date 인자로 하루치만 읽기
  [ ] 타입 변환, 완전 중복 제거
  [ ] category_code 를 대/중분류로 나누기 (예: electronics.smartphone -> electronics, smartphone)
  [ ] overwritePartitions 로 멱등 쓰기 (dynamic overwrite 설정 확인)
  [ ] ops.load_log 에 raw/silver/중복 건수 + 전일 대비 증감 기록
"""
import argparse

from pyspark.sql import SparkSession


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--date", required=True)
    a = p.parse_args()

    spark = (SparkSession.builder.appName(f"bronze_to_silver_{a.date}")
             .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
             .getOrCreate())

    raise NotImplementedError("여기부터 작성하세요")


if __name__ == "__main__":
    main()
