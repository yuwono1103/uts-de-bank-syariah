# Event-Driven Medallion Data Lakehouse — Perbankan Syariah (3-Node Distributed Setup)

**Mata Kuliah:** Data Engineering & Sistem Terdistribusi — STMIK Tazkia  
**Pengembang:** M Shaadam Haidar Yuwono (`yuwono1103`)  
**Repositori:** [github.com/yuwono1103/uts-de-bank-syariah](https://github.com/yuwono1103/uts-de-bank-syariah)

Sistem *end-to-end* *Event-Driven Data Lakehouse* untuk transaksi perbankan syariah (*Murabahah, Musyarakah, Mudharabah, Ijarah, Wadiah*) yang mengintegrasikan layanan *microservices* **Go + PostgreSQL**, *message broker* **NATS JetStream**, penyimpanan objek **MinIO** (arsitektur **Medallion: Bronze – Silver – Gold**), orkestrasi **Apache Airflow + DuckDB**, serta **Dashboard Analitik Streamlit** lintas tiga mesin fisik menggunakan jaringan *mesh* VPN **Tailscale**.

---

## 1. Arsitektur Sistem (3-Node Tailscale Mesh)

Seluruh layanan terdistribusi pada tiga simpul fisik yang terhubung melalui IP virtual Tailscale tanpa memerlukan *port forwarding* router publik:

~~~mermaid
flowchart LR
    subgraph NODE_A["Node A — Laptop (WSL2 Ubuntu | 100.73.190.30)"]
        API["Go Microservice API<br/>(:8000)"]
        PG_BANK[("PostgreSQL Transaksi<br/>bank_syariah (:5433)")]
        API -->|1. ACID Insert| PG_BANK
    end

    subgraph NODE_B["Node B — PC Lab 1 (Debian 13)"]
        NATS["NATS JetStream<br/>Stream: BANK (:4222 / :8222)"]
        ING["Bronze Ingestor<br/>(Python Pull Consumer)"]
        MINIO[("MinIO Object Storage<br/>Bucket: lakehouse (:9000 / :9001)")]
        NATS -->|3. Pull & ACK| ING
        ING -->|4. Raw Parquet| MINIO
    end

    subgraph NODE_C["Node C — PC Lab 2 (Debian 13)"]
        AF["Apache Airflow + DuckDB<br/>DAG: bank_syariah_uts (:8080)"]
        DQ{"Data Quality Gate<br/>(ALL_PASSED)"}
        ST["Dashboard Streamlit<br/>(:8501)"]
        AF -->|5. Bronze -> Silver| DQ
        DQ -->|6. Silver -> Gold| MINIO
        MINIO -->|7. Query Gold Parquet| ST
    end

    API ==>|2. Publish Event via Tailscale| NATS
    MINIO <==>|Read/Write Medallion| AF
~~~

---

## 2. Struktur Repositori

~~~text
uts-de-bank-syariah/
├── services/bank-api/          # Microservice Go (REST API) + integrasi PostgreSQL & NATS JetStream
│   ├── main.go                 # Endpoint /health, /api/v1/transaksi, & /api/v1/transaksi/seed
│   ├── go.mod
│   └── Dockerfile
├── ingestion/
│   ├── producer_sister.py      # Simulator producer awal (Pre-Midterm)
│   └── ingestor.py             # Pull consumer NATS JetStream -> MinIO Bronze Parquet
├── dags/
│   ├── bank_syariah_uts.py     # Orkestrasi DAG Airflow (5 task idempoten)
│   └── transform_lakehouse.py  # Transformasi DuckDB (Bronze -> Silver -> Gold & grafik)
├── checks/
│   ├── uji_sabotase.sh         # Skrip otomatisasi uji fault tolerance & sabotase jaringan
│   └── hasil_uji_sabotase.txt  # Log bukti hasil pengujian zero silent data loss
├── dashboard/
│   ├── app.py                  # Aplikasi analitik interaktif Streamlit + DuckDB httpfs
│   ├── requirements.txt
│   └── Dockerfile
├── deploy/
│   ├── node-a/docker-compose.yml  # Stack Node A: PostgreSQL Bank + Go API
│   ├── node-b/docker-compose.yml  # Stack Node B: NATS JetStream + MinIO + Bronze Ingestor
│   └── node-c/docker-compose.yml  # Stack Node C: Airflow + Postgres Metadata + Dashboard
├── docker-compose.yml          # Stack all-in-one untuk pengujian lokal di 1 host
├── Dockerfile.airflow          # Custom Airflow image (DuckDB httpfs, PyArrow, NumPy < 2)
└── .env.example                # Template variabel lingkungan & host IP Tailscale
~~~

---

## 3. Arsitektur Medallion & Tata Kelola Data

1. **Bronze Layer (`s3://lakehouse/bronze/transaksi/tgl=YYYY-MM-DD/*.parquet`)**
   * Menyimpan *raw event* JSON dari subjek `bank.transaksi.dibuat` dalam format Apache Parquet terpartisi berdasarkan tanggal transaksi.
   * Dilengkapi metadata audit: `_ingested_at`, `_source`, dan `_batch_id`.
2. **Silver Layer (`s3://lakehouse/silver/transaksi/transaksi_clean.parquet`)**
   * **Deduplikasi:** Menghapus duplikasi *event* berdasarkan `trx_id` (mendukung *at-least-once delivery* NATS).
   * **Data Masking PII:** Melakukan *hashing* MD5 terhadap kolom sensitif `nasabah_id` dan `rekening_id` menjadi `nasabah_hash` dan `rekening_hash`.
   * **Validasi Kontrak & Data Quality Gate:** Memastikan `nominal > 0`, `jenis_akad` valid (`murabahah`, `musyarakah`, `mudharabah`, `ijarah`, `wadiah`), tanpa nilai `NULL`, serta berhenti otomatis jika status pemeriksaan bukan `ALL_PASSED`.
3. **Gold Layer (`s3://lakehouse/gold/rekap_akad_cabang.parquet`)**
   * Tabel agregasi siap analitik yang menghitung `jumlah_transaksi`, `total_nominal`, dan `rata_rata_nominal` per `cabang_id`, `jenis_akad`, dan `jenis_transaksi` untuk dikonsumsi langsung oleh Dashboard Streamlit.

---

## 4. Panduan Menjalankan Sistem

### A. Mode Pengujian Single-Node (Laptop / WSL2)

~~~bash
cp .env.example .env
docker compose up -d --build

# Cek kesehatan layanan Go API, PostgreSQL, dan NATS
curl -s http://localhost:8000/health

# Kirim 50 transaksi baru ke PostgreSQL -> NATS JetStream
curl -s -X POST "http://localhost:8000/api/v1/transaksi/seed?jumlah=50"

# Tarik pesan dari NATS ke MinIO Bronze
docker compose exec airflow python /opt/airflow/ingestion/ingestor.py
~~~

### B. Mode Produksi Terdistribusi 3-Node (Tailscale VPN)

1. **Node B — PC Lab 1 (NATS + MinIO + Bronze Ingestor):**
   ~~~bash
   cp .env.example .env
   cd deploy/node-b && docker compose --env-file ../../.env up -d
   ~~~
2. **Node C — PC Lab 2 (Airflow + Dashboard Streamlit):**
   ~~~bash
   cp .env.example .env
   sed -i "s/NODE_B_HOST=localhost/NODE_B_HOST=<IP_TAILSCALE_NODE_B>/g" .env
   cd deploy/node-c && docker compose --env-file ../../.env up -d --build
   ~~~
3. **Node A — Laptop WSL2 (Go API + PostgreSQL):**
   ~~~bash
   cp .env.example .env
   sed -i "s/NODE_B_HOST=localhost/NODE_B_HOST=<IP_TAILSCALE_NODE_B>/g" .env
   cd deploy/node-a && docker compose --env-file ../../.env up -d --build
   ~~~

---

## 5. Daftar Layanan & Port

| Simpul | Layanan | Port | Keterangan |
| :--- | :--- | :--- | :--- |
| **Node A** | Go Bank Syariah API | `8000` | REST API transaksi & *publisher* NATS |
| **Node A** | PostgreSQL (`bank_syariah`) | `5433` | Penyimpanan transaksional & audit status *publish* |
| **Node B** | NATS JetStream | `4222` / `8222` | *Message broker* & endpoint monitoring `/jsz` |
| **Node B** | MinIO Object Storage | `9000` / `9001` | S3 API (`9000`) & Web Console (`9001`) |
| **Node C** | Apache Airflow Webserver | `8080` | Orkestrasi pipeline Medallion (`admin` / `admin`) |
| **Node C** | Dashboard Streamlit | `8501` | Visualisasi analitik Gold & audit *masking* Silver |

---

## 6. Hasil Pengujian Fault Tolerance & Sabotase Jaringan

Pengujian dilakukan menggunakan skrip otomatis `checks/uji_sabotase.sh` untuk memverifikasi ketahanan sistem (*zero silent data loss*) saat terjadi gangguan komponen:

| Tahap Pengujian | Skenario Gangguan | Baris PostgreSQL | Total Pesan Stream `BANK` | Antrean Tertahan (`num_pending`) | Hasil & Perilaku Sistem |
| :--- | :--- | :---: | :---: | :---: | :--- |
| **Tahap 0 (Baseline)** | Kondisi normal seluruh layanan aktif | `50` | `250` | `0` | Seluruh transaksi tersinkronisasi ke MinIO |
| **Tahap 1 (Storage Down)** | Kontainer `minio` di-pause, kirim `30` transaksi | `80` (`+30`) | `280` (`+30`) | `30` | JetStream menahan 30 pesan di disk tanpa kehilangan data |
| **Tahap 2 (Recovery)** | Kontainer `minio` di-unpause, jalankan `ingestor.py` | `80` | `280` | `0` | Seluruh 30 pesan tertunda masuk ke Bronze & ter-ACK |
| **Tahap 3 (Broker Down)** | Kontainer `nats` di-pause, kirim `1` transaksi | `81` (`+1`) | `280` | `0` | API mengembalikan HTTP `500`; PostgreSQL mencatat `1` baris `status_publish='PENDING'` |
