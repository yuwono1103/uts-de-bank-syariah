# Catatan Penggunaan Alat Bantu AI (`AI-USAGE.md`)

Sesuai ketentuan pengerjaan UTS Data Engineering, berikut rincian pemanfaatan alat bantu AI selama proses pengembangan tahap 1 (`uts-update-1`):

* **Alat yang Digunakan**: Gemini (Google AI).
* **Bagian yang Dibantu AI**:
  * **Referensi Sintaks & Boilerplate**: Memberikan contoh penggunaan library `nats-py` (JetStream *pull consumer*) dan `pyarrow` sebagai acuan awal penulisan skrip *ingestion*.
  * **Perapian Dokumentasi**: Membantu merapikan struktur direktori multi-node (`deploy/node-a`, `node-b`, `node-c`) serta sintaks diagram arsitektur Mermaid pada `README.md`.
  * **Troubleshooting Lingkungan Lokal**: Membantu mendiagnosis kendala integrasi Docker Desktop dengan WSL2 Ubuntu dan pemisahan konfigurasi port layanan.
* **Perancangan, Perubahan, & Validasi Mandiri**:
  * Merancang domain kasus Perbankan Syariah beserta struktur atribut transaksi (`trx_id`, `nasabah_id`, `rekening_id`, `cabang_id`, `jenis_akad`, `nominal`) dan metadata lapisan Bronze (`_ingested_at`, `_source`, `_batch_id`).
  * Mengatur seluruh variabel koneksi lingkungan (`.env`), konfigurasi Docker Compose lokal, serta menyesuaikan *image* Airflow agar ringan dijalankan pada perangkat pengembangan.
  * Menjalankan pengujian *end-to-end* secara mandiri di WSL Ubuntu, memverifikasi isi berkas Parquet menggunakan kueri DuckDB, serta memastikan eksekusi DAG Airflow dan penyimpanan partisi MinIO berjalan sesuai spesifikasi.