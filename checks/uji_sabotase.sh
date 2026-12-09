#!/usr/bin/env bash
set -e

case "${1:-inject}" in
  inject)
    echo "[1] Menyuntikkan 1 transaksi cacat (nominal=-750000, akad=Riba_Invalid) ke NATS Node A & MinIO Bronze..."
    docker exec node_c_airflow python /opt/airflow/ingestion/ingestor.py --inject-bad
    echo "[2] Memicu DAG Airflow bank_syariah_uts (Task data_quality_gate HARUS GAGAL dan menahan update Gold)..."
    docker exec node_c_airflow airflow dags trigger bank_syariah_uts
    echo "Buka http://localhost:8080 di Node C untuk melihat data_quality_gate berwarna merah (FAILED) dan silver_to_gold tertahan (UPSTREAM_FAILED)."
    ;;
  clean)
    echo "[1] Membersihkan file Parquet sabotase dari MinIO Bronze..."
    docker exec node_c_airflow python /opt/airflow/ingestion/ingestor.py --clean-bad
    echo "[2] Memicu ulang DAG Airflow bank_syariah_uts agar kembali hijau..."
    docker exec node_c_airflow airflow dags trigger bank_syariah_uts
    echo "Selesai! Pipeline kembali normal."
    ;;
  *)
    echo "Penggunaan: bash checks/uji_sabotase.sh [inject|clean]"
    ;;
esac
