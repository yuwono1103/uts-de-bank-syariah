import os
import boto3
import pendulum
from airflow.decorators import dag, task


@dag(
    dag_id="bank_syariah_uts",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 11, 30, tz="Asia/Jakarta"),
    catchup=False,
    max_active_runs=1,
    tags=["uts", "stage-1", "bank-syariah"],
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
    def transformasi_silver_gold_placeholder(jumlah_file: int):
        print(f"Siap memproses {jumlah_file} file Bronze ke Silver & Gold (tahap berikutnya: integrasi dbt + DuckDB).")

    transformasi_silver_gold_placeholder(cek_bronze())


bank_syariah_uts()
