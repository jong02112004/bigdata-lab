"""
참고용 Airflow DAG (이 레포의 Docker 환경에는 Airflow 가 없습니다).
Airflow 를 bigdatalab 네트워크에 붙이고 apache-airflow-providers-apache-spark 를 설치하면
아래처럼 날짜별 Spark 잡을 스케줄·백필할 수 있습니다.

백필: airflow dags backfill daily_events -s 2026-11-01 -e 2026-11-30
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

with DAG(
    dag_id="daily_events",
    start_date=datetime(2026, 11, 1),
    schedule="0 3 * * *",           # 매일 03시: 전날 데이터 처리
    catchup=True,                   # 과거 날짜도 순서대로 실행 (= 백필)
    max_active_runs=2,              # 백필 때 클러스터 독점 방지
    default_args={"retries": 2, "retry_delay": timedelta(minutes=10)},
) as dag:
    SparkSubmitOperator(
        task_id="daily_load",
        conn_id="spark_default",    # spark://spark-master:7077
        application="/modules/07-incremental-backfill/lab07_daily_load.py",
        application_args=["--date", "{{ ds }}"],
        conf={"spark.sql.sources.partitionOverwriteMode": "dynamic"},
    )
