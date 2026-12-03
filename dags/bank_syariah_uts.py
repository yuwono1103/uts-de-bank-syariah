import os
import sys
import boto3
import pendulum
from airflow.decorators import dag, task

sys.path.insert(0, os.path.dirname(__file__))
from transform_lakehouse import (
    run_bronze_to_silver,
    run_data_quality_checks,
    run_silver_to_gold,
    generate_gold_chart,
)


@dag(
    dag_id="bank_syariah_uts",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 11, 30, tz="Asia/Jakarta"),
    catchup=False,
    max_active_runs=1,
    tags=["uts", "pre-midterm", "bank-syariah"],
)
def bank_syariah_uts():
    @task
    def cek_bronze():
        s3 = boto3.client(
            "s3",
            endpoint_url=os.getenv("MINIO_ENDPOINT", "http://minio:9000"),
            aws_access_key_id=os.getenv("MINIO_ROOT_USER", "minioadmin"),
            aws_secret_access_key=os.getenv("MINIO_ROOT_PASSWORD", "minioadmin"),
            region_name="us-east-1",
        )
        resp = s3.list_objects_v2(Bucket="lakehouse", Prefix="bronze/transaksi/")
        files = [obj["Key"] for obj in resp.get("Contents", [])]
        print(f"Ditemukan {len(files)} file Parquet di Bronze:", files)
        if not files:
            raise ValueError("Data Bronze masih kosong!")
        return len(files)

    @task
    def bronze_to_silver(_jumlah_file: int):
        return run_bronze_to_silver()

    @task
    def data_quality_gate(_silver_rows: int):
        return run_data_quality_checks()

    @task
    def silver_to_gold(_dq_result: dict):
        return run_silver_to_gold()

    @task
    def generate_gold_output(_gold_rows: int):
        return generate_gold_chart()

    f_bronze = cek_bronze()
    f_silver = bronze_to_silver(f_bronze)
    f_dq = data_quality_gate(f_silver)
    f_gold = silver_to_gold(f_dq)
    generate_gold_output(f_gold)


bank_syariah_uts()
