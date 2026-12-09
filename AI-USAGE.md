# Dokumentasi Penggunaan AI (`AI-USAGE.md`)

**Mata Kuliah:** Data Engineering - Midterm Project (`uts-de-bank-syariah`)
**Kelompok 8:** Muhammad Shaadam Haidar Yuwono (`241552010005`) & Muhammad Labib (`241552010009`)

## 1. Perangkat AI
- **Model:** Google Gemini
- **Peran:** Asisten perancangan skema integrasi NATS-MinIO-DuckDB, debugging jaringan lintas node (Tailscale & WSL2 portproxy), pengujian Data Quality Gate, serta penyuntingan dokumentasi teknis.

## 2. Ringkasan Kontribusi & Verifikasi
- **Integrasi Sister -> Bronze:** Menyelaraskan payload `BankTransaksiEvent` ke format Parquet MinIO dan menguji langsung dari NATS Node A (`100.73.190.30:4222`).
- **Jaringan 3 Mesin:** Mengatasi bentrok port `9000` di PC Lab Debian dan mengonfigurasi `netsh interface portproxy` serta firewall di Node A dan Node C.
- **Medallion ETL & 6 DQ Gate:** Memvalidasi kueri DuckDB (`httpfs`), masking PII Silver, *stated grain* Gold, serta simulasi injeksi data cacat (`TRX-SABOTASE`) di Airflow UI.
- **Dashboard & ML Anomaly Detection:** Memvalidasi visualisasi 3 pertanyaan bisnis dan deteksi anomali *Modified Z-Score (MAD)* terhadap 13 transaksi riil.

## 3. Pernyataan Integritas Akademik
Seluruh kode sumber, konfigurasi Docker Compose, pipeline Airflow, dan pengujian pada repositori ini telah dijalankan dan diverifikasi langsung pada tiga mesin fisik oleh anggota Kelompok 8.
