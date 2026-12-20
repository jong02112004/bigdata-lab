"""
캡스톤: Silver -> Gold 마트. sql/ 폴더의 SQL 파일을 날짜만 바꿔 실행합니다.

TODO
  [ ] sql/*.sql 을 읽어 '{{ date }}' 를 --date 값으로 치환
  [ ] 각 결과를 iceberg.gold.<파일명에서 gold_ 뗀 이름> 에 overwritePartitions
  [ ] 마트별 실행 시간을 출력 (튜닝 전후 비교용)
"""
import argparse
import pathlib

from pyspark.sql import SparkSession

SQL_DIR = pathlib.Path(__file__).resolve().parent.parent / "sql"


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--date", required=True)
    a = p.parse_args()

    spark = (SparkSession.builder.appName(f"silver_to_gold_{a.date}")
             .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
             .getOrCreate())

    for f in sorted(SQL_DIR.glob("gold_*.sql")):
        sql = f.read_text().replace("{{ date }}", a.date)
        raise NotImplementedError(f"{f.name} 실행 코드를 작성하세요")


if __name__ == "__main__":
    main()
