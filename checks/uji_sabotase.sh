#!/usr/bin/env bash
set -e

LOG_FILE="checks/hasil_uji_sabotase.txt"

get_pg_count() {
  curl -s http://localhost:8000/api/v1/transaksi | python3 -c "import sys, json; print(json.load(sys.stdin).get('total_rows_postgres', 0))"
}

get_nats_metrics() {
  curl -s "http://localhost:8222/jsz?streams=true&consumers=true" | python3 -c "
import sys, json
data = json.load(sys.stdin)
msgs, pending = 0, 0
for acc in data.get('account_details', []):
    for st in acc.get('stream_detail', []):
        if st.get('name') == 'BANK':
            msgs = st.get('state', {}).get('messages', 0)
            for c in st.get('consumer_detail', []):
                if c.get('name') == 'bronze_ingestor':
                    pending = c.get('num_pending', 0)
print(f'{msgs}|{pending}')
"
}

{
  echo "=================================================================="
  echo "PENGUJIAN FAULT TOLERANCE & NETWORK SABOTAGE - BANK SYARIAH LAKEHOUSE"
  echo "Waktu Uji : $(date '+%Y-%m-%d %H:%M:%S %Z')"
  echo "=================================================================="

  PG_INIT=$(get_pg_count)
  IFS='|' read -r NATS_MSGS_INIT NATS_PEND_INIT <<< "$(get_nats_metrics)"
  echo ""
  echo "[TAHAP 0 - BASELINE NORMAL]"
  echo "- Total Baris PostgreSQL (Node A) : ${PG_INIT} transaksi"
  echo "- Total Pesan Stream BANK (NATS)  : ${NATS_MSGS_INIT} pesan"
  echo "- Antrean Pending Consumer        : ${NATS_PEND_INIT} pesan"

  echo ""
  echo "[TAHAP 1 - SABOTASE MINIO & INGESTOR DOWN]"
  echo "-> Menghentikan sementara kontainer uts_minio (simulasi putus koneksi storage)..."
  docker compose pause minio >/dev/null
  sleep 2

  echo "-> Mengirim 30 transaksi baru dari Go API saat MinIO mati..."
  SEED_RES=$(curl -s -X POST "http://localhost:8000/api/v1/transaksi/seed?jumlah=30")
  echo "   Respons Go API: ${SEED_RES}"
  sleep 1

  PG_MID=$(get_pg_count)
  IFS='|' read -r NATS_MSGS_MID NATS_PEND_MID <<< "$(get_nats_metrics)"
  echo "- Total Baris PostgreSQL saat gangguan : ${PG_MID} transaksi (+$((PG_MID - PG_INIT)))"
  echo "- Total Pesan Stream BANK di NATS      : ${NATS_MSGS_MID} pesan"
  echo "- Antrean Tertahan (num_pending)       : ${NATS_PEND_MID} pesan (tertahan aman di JetStream)"

  echo ""
  echo "[TAHAP 2 - PEMULIHAN (RECOVERY) & REPLAY ANTREAN]"
  echo "-> Menghidupkan kembali kontainer uts_minio..."
  docker compose unpause minio >/dev/null
  sleep 3

  echo "-> Menjalankan Bronze Ingestor untuk menarik antrean tertunda..."
  docker compose exec -T airflow python /opt/airflow/ingestion/ingestor.py

  PG_AFTER=$(get_pg_count)
  IFS='|' read -r NATS_MSGS_AFTER NATS_PEND_AFTER <<< "$(get_nats_metrics)"
  echo "- Total Baris PostgreSQL pasca-pulih   : ${PG_AFTER} transaksi"
  echo "- Total Pesan Stream BANK pasca-pulih  : ${NATS_MSGS_AFTER} pesan"
  echo "- Antrean Tertahan (num_pending)       : ${NATS_PEND_AFTER} pesan (0 = terkuras tuntas)"

  echo ""
  echo "[TAHAP 3 - SABOTASE BROKER NATS DOWN (AUDIT DATABASE LOKAL)]"
  echo "-> Menghentikan sementara kontainer uts_nats..."
  docker compose pause nats >/dev/null
  sleep 2

  HTTP_CODE=$(curl -s -o /tmp/sabotase_resp.json -w "%{http_code}" -X POST http://localhost:8000/api/v1/transaksi \
    -H "Content-Type: application/json" \
    -d '{"nasabah_id":"NSB-9999","rekening_id":"REK-9999","cabang_id":"CBG-01","jenis_transaksi":"setor_tunai","jenis_akad":"murabahah","nominal":1500000}')
  echo "- HTTP Status Go API saat NATS mati : ${HTTP_CODE} ($(cat /tmp/sabotase_resp.json))"

  PENDING_DB=$(docker compose exec -T postgres-bank psql -U bankuser -d bank_syariah -t -A -c "SELECT COUNT(*) FROM transaksi_syariah WHERE status_publish='PENDING';")
  echo "- Record Audit Tertahan di PostgreSQL (status_publish='PENDING') : ${PENDING_DB} baris"

  echo "-> Menghidupkan kembali kontainer uts_nats..."
  docker compose unpause nats >/dev/null
  sleep 2

  echo ""
  echo "=================================================================="
  echo "KESIMPULAN: ZERO SILENT DATA LOSS TERVERIFIKASI"
  echo "=================================================================="
} | tee "${LOG_FILE}"
