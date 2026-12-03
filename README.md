# Pipeline Data End-to-End Layanan Perbankan Syariah (UTS Data Engineering)

Repositori ini berisi implementasi pipeline data *end-to-end* yang menghubungkan aplikasi *microservices* layanan Perbankan Syariah (UTS Sistem Terdistribusi) menuju *Medallion Data Lakehouse* (Bronze–Silver–Gold) dan Dashboard analitik.

## 1. Diagram Arsitektur Sistem

```mermaid
flowchart LR
    subgraph NodeA["Node A: Aplikasi Microservices (UTS SisTer)"]
        App["Service Bank Syariah (Go / Producer)"]
        PG[("PostgreSQL OLTP")]
        App --> PG
    end

    subgraph NodeB["Node B: Message Broker & Data Lake"]
        NATS["NATS JetStream (Stream: BANK)"]
        Ingestor["Pull Consumer Ingestor (Python + PyArrow)"]
        MinIO[("MinIO Object Storage: Bronze / Silver / Gold")]
        NATS --> Ingestor --> MinIO
    end

    subgraph NodeC["Node C: Orkestrasi, Transformasi & Serving"]
        Airflow["Apache Airflow (DAG Terjadwal & Idempotent)"]
        DBT["dbt + DuckDB (Silver, Gold & Data Quality Gate)"]
        Dash["Dashboard Analitik (Streamlit)"]
        Airflow --> DBT --> Dash
    end

    App -- "Event fire-and-forget (JSON)" --> NATS
    MinIO -- "Parquet partisi tgl" --> DBT
    DBT -- "Tabel Gold" --> MinIO
```

## 2. Progres yang Sudah Berjalan (`uts-update-1`)

1. **Infrastruktur Kontainer Awal**: NATS JetStream (`nats:2.10-alpine`), MinIO (`chainguard/minio`), PostgreSQL 16, dan Apache Airflow (`LocalExecutor`) berjalan terintegrasi melalui Docker Compose.
2. **Ingestion Event ke NATS JetStream**: Simulasi *producer* transaksi perbankan syariah (`ingestion/producer_sister.py`) berhasil menerbitkan 200 *event* JSON (`bank.transaksi.dibuat`) ke stream `BANK` dengan header deduplikasi `Nats-Msg-Id`.
3. **Consumer ke Bronze Parquet**: *Pull consumer* (`ingestion/ingestor.py`) menarik pesan dari NATS, menambahkan metadata `_ingested_at`, `_source`, dan `_batch_id`, menulis berkas Parquet berpartisi tanggal ke `s3://lakehouse/bronze/transaksi/tgl=2026-11-30/`, lalu mengirimkan `ACK` setelah penyimpanan sukses.
4. **Kerangka Orkestrasi Airflow**: DAG `bank_syariah_uts` (`dags/bank_syariah_uts.py`) aktif memverifikasi ketersediaan partisi Bronze di MinIO.

### Bukti Tangkapan Layar

#### a. Ingestion NATS JetStream & Verifikasi Parquet Bronze via DuckDB
![Ingestion NATS dan Verifikasi Bronze](docs/01-nats-ingestion.png)

#### b. Partisi Parquet di Bucket MinIO (`lakehouse/bronze/transaksi/tgl=2026-11-30/`)
![MinIO Bronze Parquet](docs/02-minio-bronze.png)

#### c. Eksekusi DAG Apache Airflow (`bank_syariah_uts`)
![Airflow DAG Run Success](docs/03-airflow-dag.png)

## 3. Bagian yang Belum Berjalan, Kendala (*Blockers*), & Rencana Kerja

* **Belum Berjalan**:
  * Integrasi langsung dari kode layanan *microservices* Go (UTS Sistem Terdistribusi) ke NATS.
  * Transformasi penuh **Silver** (deduplikasi `trx_id`, standardisasi jenis akad, serta *masking* PII nasabah/rekening) dan **Gold** (*star schema* dengan *grain* harian per cabang dan jenis akad) menggunakan `dbt` + DuckDB.
  * Implementasi minimal 5 aturan *Data Quality Gate* yang menghentikan pembaruan tabel Gold apabila pengujian gagal.
  * Aplikasi Dashboard Streamlit untuk menjawab minimal 3 pertanyaan bisnis.
  * Pemisahan deployment ke **3 komputer fisik/VM Debian 13** di laboratorium menggunakan konfigurasi `deploy/node-a`, `deploy/node-b`, dan `deploy/node-c`.
* **Kendala (*Blockers*)**:
  * Tiga unit komputer laboratorium berbasis Debian 13 belum siap digunakan untuk pengujian jaringan lintas *host*, sehingga seluruh layanan sementara dijalankan dalam satu lingkungan Docker lokal sebelum dipisahkan berdasarkan alamat IP masing-masing node.
* **Rencana Kerja Menuju 10 Desember 2026**:
  * **1–3 Desember**: Integrasi *producer* dari aplikasi UTS Sistem Terdistribusi dan penyempurnaan *ingestor* NATS.
  * **4–5 Desember**: Penyelesaian model `dbt` Silver & Gold, *idempotency backfill*, dan minimal 5 *data quality test* (target Pra-UTS).
  * **6–7 Desember**: Pembuatan Dashboard analitik dan pengujian deployment lintas 3 komputer lab Debian 13.
  * **8–10 Desember**: Uji ketahanan (*sabotage test*), penyusunan Laporan PDF ber-screenshot, dan penulisan Paper format IEEE Access.

## 4. Pembagian Kerja Anggota Kelompok (2 Orang)

| Anggota | Fokus Node & Komponen | Rincian Tanggung Jawab |
| :--- | :--- | :--- |
| **Muhammad Shaadam Haidar Yuwono** | **Node A & Node B** (Aplikasi, Ingestion & Storage) | Menyiapkan layanan *microservices* Bank Syariah (UTS SisTer), penerbitan *event* ke NATS JetStream, *pull consumer ingestor* ke MinIO Bronze Parquet, konfigurasi jaringan 3 node, serta penyusunan paper IEEE Access. |
| **Muhammad Labib** | **Node C** (Orkestrasi, Transformasi & Dashboard) | Mengembangkan DAG Apache Airflow *idempotent*, model `dbt` Silver & Gold beserta *masking* PII, minimal 5 aturan *data quality gate*, Dashboard analitik bisnis, serta dokumentasi laporan pengujian. |

## 5. Cara Menjalankan (Tahap Pengembangan Lokal)

```bash
cp .env.example .env
docker compose up -d --build
docker compose exec airflow python3 /opt/airflow/ingestion/producer_sister.py
docker compose exec airflow python3 /opt/airflow/ingestion/ingestor.py
```
## 5. Progres Pre-Midterm (Bronze - Silver - Gold & Data Quality)
- **Transformasi Silver & Gold (`dags/transform_lakehouse.py`)**: Deduplikasi `trx_id`, standardisasi format akad, hashing PII (`nasabah_id` & `rekening_id`), dan agregasi tabel Gold `rekap_akad_cabang.parquet`.
- **Data Quality Gate**: 4 aturan validasi otomatis (`DQ-1` tidak kosong, `DQ-2` unik `trx_id`, `DQ-3` nominal > 0, `DQ-4` akad valid) lulus (`ALL_PASSED`).
- **Idempotent Airflow DAG (`dags/bank_syariah_uts.py`)**: Alur `cek_bronze >> bronze_to_silver >> data_quality_gate >> silver_to_gold >> generate_gold_output` teruji berjalan ulang tanpa duplikasi data.
