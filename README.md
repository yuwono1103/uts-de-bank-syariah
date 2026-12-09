# UTS Data Engineering - Lakehouse Pipeline Perbankan Syariah (`uts-de-bank-syariah`)

**Kelompok 8 - Teknik Informatika, STMIK Tazkia**
- **Muhammad Shaadam Haidar Yuwono** (`241552010005`) - Arsitektur Lakehouse, Bronze Ingestor, Transformasi Medallion (DuckDB), 6 Aturan Data Quality Gate, dan Laporan Teknis
- **Muhammad Labib** (`241552010009`) - Orkestrasi Apache Airflow (Node C), Dashboard Streamlit dan ML Anomaly Detection, Pengujian Lintas Node, dan Paper IEEE Access

Repositori ini mengimplementasikan pipeline **Data Engineering terdistribusi lintas 3 mesin fisik (Tailscale Mesh VPN)** yang mengambil aliran event transaksi secara *real-time* dari aplikasi microservices **UTS Sistem Terdistribusi** (`uts-sister-bank-syariah`), menyimpannya ke Data Lake **MinIO** berarsitektur **Medallion (Bronze -> Silver -> Gold)**, memvalidasi kualitas data dengan mekanisme *hard-stop* pada **Apache Airflow**, serta menyajikan analitik bisnis dan deteksi anomali berbasis *Machine Learning* di **Streamlit**.

## 1. Arsitektur 3 Node Tailscale
- **Node A (`100.73.190.30` - Laptop WSL2 Ubuntu):** Next.js Frontend (`:3000`), Nginx Gateway (`:8088`), `account-service` (`:8081`), PostgreSQL, dan **NATS JetStream (`:4222`, stream `BANK`)**.
- **Node B (`100.78.127.102` - PC Lab Debian 13):** `transaction-service` (`:8082`), `notification-statement-service` (`:8084`), **MinIO Data Lake (`:9000`/`:9001`, bucket `lakehouse`)**, dan **Bronze Ingestor**.
- **Node C (`100.83.153.96` - Laptop Windows 11):** `financing-service` (`:8083`), **Apache Airflow (`:8080`)**, **DuckDB**, dan **Dashboard Streamlit + ML (`:8501`)**.

## 2. Pemodelan Medallion & Stated Grain
1. **Bronze (`s3://lakehouse/bronze/transaksi/tgl=YYYY-MM-DD/*.parquet`):** Event transaksi mentah NATS JetStream format Parquet dengan metadata `_ingested_at`, `_source`, dan `_batch_id`.
2. **Silver (`s3://lakehouse/silver/transaksi/transaksi_clean.parquet`):** Deduplikasi idempoten (`ROW_NUMBER() OVER (PARTITION BY trx_id ORDER BY occurred_at DESC)`), standarisasi tipe data, serta *masking* PII (`NSB-<md5_8>`, `REK-<md5_8>`, `7001****002`) dengan mempertahankan `trace_id`.
3. **Data Quality Gate (6 Aturan Hard-Stop):** `DQ-1` Completeness, `DQ-2` Uniqueness `trx_id`, `DQ-3` Nominal `0 < nominal <= 10 Miliar`, `DQ-4` Saldo akhir `>= 0`, `DQ-5` Domain akad syariah (`murabahah`, `musyarakah`, `mudharabah`, `ijarah`, `wadiah`), dan `DQ-6` Freshness timestamp.
4. **Gold Layer (Stated Grain Eksplisit):**
   - `gold/rekap_akad_cabang.parquet`: **1 baris per `tanggal_trx x cabang_id x jenis_akad x jenis_transaksi x source_service`**.
   - `gold/profil_nasabah_gold.parquet`: **1 baris per `nasabah_hash`**.

## 3. Cara Menjalankan (1 Perintah per Node)
- **Node A (`100.73.190.30`):** `docker compose -f ../uts-sister-bank-syariah/docker-compose.node-a.yml up -d`
- **Node B (`100.78.127.102`):** `cd deploy/node-b && docker compose --env-file ../../.env up -d`
- **Node C (`100.83.153.96`):** `cd deploy/node-c && docker compose --env-file ../../.env up -d --build`

## 4. Simulasi Sabotase Data Quality Gate
```bash
docker exec node_c_airflow python /opt/airflow/ingestion/ingestor.py --inject-bad
docker exec node_c_airflow airflow dags trigger bank_syariah_uts
docker exec node_c_airflow python /opt/airflow/ingestion/ingestor.py --clean-bad
docker exec node_c_airflow airflow dags trigger bank_syariah_uts
```
