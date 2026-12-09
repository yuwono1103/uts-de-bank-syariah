import os
import duckdb


def _get_duckdb_s3_conn():
    endpoint = (
        os.getenv("MINIO_ENDPOINT", "http://minio:9000")
        .replace("http://", "")
        .replace("https://", "")
    )
    user = os.getenv("MINIO_ROOT_USER", "minioadmin")
    password = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin")

    con = duckdb.connect()
    con.execute("LOAD httpfs;")
    con.execute(f"SET s3_endpoint='{endpoint}';")
    con.execute(f"SET s3_access_key_id='{user}';")
    con.execute(f"SET s3_secret_access_key='{password}';")
    con.execute("SET s3_use_ssl=false;")
    con.execute("SET s3_url_style='path';")
    return con


def run_bronze_to_silver():
    con = _get_duckdb_s3_conn()
    bronze_path = "s3://lakehouse/bronze/transaksi/**/*.parquet"
    silver_path = "s3://lakehouse/silver/transaksi/transaksi_clean.parquet"

    query = f"""
    COPY (
        WITH ranked AS (
            SELECT
                TRIM(CAST(trx_id AS VARCHAR)) AS trx_id,
                'NSB-' || SUBSTR(MD5(TRIM(CAST(nasabah_id AS VARCHAR))), 1, 8) AS nasabah_hash,
                'REK-' || SUBSTR(MD5(TRIM(CAST(rekening_id AS VARCHAR))), 1, 8) AS rekening_hash,
                CASE
                    WHEN LENGTH(TRIM(CAST(nomor_rekening AS VARCHAR))) >= 6
                    THEN SUBSTR(TRIM(CAST(nomor_rekening AS VARCHAR)), 1, 4) || '****' || RIGHT(TRIM(CAST(nomor_rekening AS VARCHAR)), 3)
                    ELSE '****'
                END AS nomor_rekening_masked,
                UPPER(TRIM(CAST(cabang_id AS VARCHAR))) AS cabang_id,
                LOWER(TRIM(CAST(jenis_transaksi AS VARCHAR))) AS jenis_transaksi,
                LOWER(TRIM(CAST(jenis_akad AS VARCHAR))) AS jenis_akad,
                CAST(nominal AS DOUBLE) AS nominal,
                CAST(saldo_akhir AS DOUBLE) AS saldo_akhir,
                TRIM(CAST(source_service AS VARCHAR)) AS source_service,
                TRIM(CAST(trace_id AS VARCHAR)) AS trace_id,
                TRY_CAST(waktu_trx AS TIMESTAMP) AS waktu_trx,
                CAST(TRY_CAST(waktu_trx AS TIMESTAMP) AS DATE) AS tanggal_trx,
                _ingested_at,
                _source,
                ROW_NUMBER() OVER (
                    PARTITION BY TRIM(CAST(trx_id AS VARCHAR))
                    ORDER BY TRY_CAST(occurred_at AS TIMESTAMP) DESC NULLS LAST, _ingested_at DESC
                ) AS rn
            FROM read_parquet('{bronze_path}', hive_partitioning=true, union_by_name=true)
            WHERE trx_id IS NOT NULL AND TRIM(CAST(trx_id AS VARCHAR)) <> ''
        )
        SELECT
            trx_id,
            nasabah_hash,
            rekening_hash,
            nomor_rekening_masked,
            cabang_id,
            jenis_transaksi,
            jenis_akad,
            nominal,
            saldo_akhir,
            source_service,
            trace_id,
            waktu_trx,
            tanggal_trx,
            _ingested_at,
            _source
        FROM ranked
        WHERE rn = 1
        ORDER BY waktu_trx
    ) TO '{silver_path}' (FORMAT PARQUET);
    """
    con.execute(query)
    total = con.execute(f"SELECT COUNT(*) FROM read_parquet('{silver_path}')").fetchone()[0]
    print(f"[SILVER] Berhasil menulis {total} baris bersih, ter-masking & terdeduplikasi ke {silver_path}")
    return total


def run_data_quality_checks():
    con = _get_duckdb_s3_conn()
    silver_path = "s3://lakehouse/silver/transaksi/transaksi_clean.parquet"

    stats = con.execute(f"""
        SELECT
            COUNT(*) AS total_rows,
            COUNT(DISTINCT trx_id) AS distinct_trx,
            COUNT(*) FILTER (
                WHERE trx_id IS NULL OR nasabah_hash IS NULL OR jenis_akad IS NULL
                   OR jenis_transaksi IS NULL OR waktu_trx IS NULL
            ) AS null_critical,
            COUNT(*) FILTER (WHERE nominal IS NULL OR nominal <= 0 OR nominal > 10000000000) AS invalid_nominal,
            COUNT(*) FILTER (WHERE saldo_akhir IS NULL OR saldo_akhir < 0) AS invalid_saldo,
            COUNT(*) FILTER (
                WHERE jenis_akad NOT IN ('murabahah', 'musyarakah', 'mudharabah', 'ijarah', 'wadiah')
                   OR jenis_transaksi NOT IN (
                       'setor_tunai', 'tarik_tunai', 'transfer_keluar', 'transfer_masuk',
                       'bayar_angsuran', 'pencairan_pembiayaan'
                   )
            ) AS invalid_domain,
            COUNT(*) FILTER (
                WHERE waktu_trx < NOW() - INTERVAL '30 days'
                   OR waktu_trx > NOW() + INTERVAL '2 hours'
            ) AS stale_or_future_rows
        FROM read_parquet('{silver_path}')
    """).fetchone()

    total_rows, distinct_trx, null_critical, invalid_nominal, invalid_saldo, invalid_domain, stale_rows = stats

    checks = [
        ("DQ-1 (Completeness): Tidak kosong & tidak ada NULL kolom wajib", total_rows > 0 and null_critical == 0, f"total_rows={total_rows}, null_critical={null_critical}"),
        ("DQ-2 (Uniqueness): Tidak ada duplikat trx_id", total_rows == distinct_trx, f"total={total_rows}, distinct={distinct_trx}"),
        ("DQ-3 (Value Range Nominal): 0 < nominal <= 10 Miliar", invalid_nominal == 0, f"invalid_nominal={invalid_nominal}"),
        ("DQ-4 (Value Range Saldo): Saldo akhir >= 0 (bebas cerukan)", invalid_saldo == 0, f"invalid_saldo={invalid_saldo}"),
        ("DQ-5 (Domain Integrity): Jenis akad & transaksi syariah valid", invalid_domain == 0, f"invalid_domain={invalid_domain}"),
        ("DQ-6 (Freshness): Timestamp transaksi segar & valid", stale_rows == 0, f"out_of_window_rows={stale_rows}"),
    ]

    print("=== HASIL DATA QUALITY GATE (6 ATURAN SILVER) ===")
    failed = []
    for name, passed, detail in checks:
        status = "PASS" if passed else "FAIL"
        print(f"[{status}] {name} -> {detail}")
        if not passed:
            failed.append(name)

    if failed:
        raise ValueError(f"DATA QUALITY GATE GAGAL (Gold Update Dihentikan): {', '.join(failed)}")

    return {"total_rows": total_rows, "status": "ALL_6_PASSED"}


def run_silver_to_gold():
    con = _get_duckdb_s3_conn()
    silver_path = "s3://lakehouse/silver/transaksi/transaksi_clean.parquet"
    gold_fact_path = "s3://lakehouse/gold/rekap_akad_cabang.parquet"
    gold_nasabah_path = "s3://lakehouse/gold/profil_nasabah_gold.parquet"

    # Tabel Gold 1 (Fact Table) — Stated Grain: tanggal_trx x cabang_id x jenis_akad x jenis_transaksi x source_service
    con.execute(f"""
    COPY (
        SELECT
            tanggal_trx,
            cabang_id,
            jenis_akad,
            jenis_transaksi,
            source_service,
            COUNT(*) AS jumlah_transaksi,
            ROUND(SUM(nominal), 2) AS total_nominal,
            ROUND(AVG(nominal), 2) AS rata_rata_nominal,
            ROUND(MAX(nominal), 2) AS maks_nominal
        FROM read_parquet('{silver_path}')
        GROUP BY 1, 2, 3, 4, 5
        ORDER BY tanggal_trx DESC, total_nominal DESC
    ) TO '{gold_fact_path}' (FORMAT PARQUET);
    """)

    # Tabel Gold 2 (Customer Dimension Summary) — Stated Grain: 1 baris per nasabah_hash
    con.execute(f"""
    COPY (
        SELECT
            nasabah_hash,
            COUNT(*) AS frekuensi_trx,
            ROUND(SUM(nominal), 2) AS total_volume_rp,
            ROUND(AVG(nominal), 2) AS rata_rata_trx_rp,
            ROUND(MAX(nominal), 2) AS trx_terbesar_rp,
            MAX(saldo_akhir) AS saldo_terakhir_rp,
            COUNT(DISTINCT jenis_akad) AS variasi_akad
        FROM read_parquet('{silver_path}')
        GROUP BY 1
        ORDER BY total_volume_rp DESC
    ) TO '{gold_nasabah_path}' (FORMAT PARQUET);
    """)

    preview = con.execute(f"""
        SELECT cabang_id, jenis_akad, SUM(jumlah_transaksi) AS total_trx, ROUND(SUM(total_nominal), 2) AS sum_nominal
        FROM read_parquet('{gold_fact_path}')
        GROUP BY 1, 2
        ORDER BY sum_nominal DESC
        LIMIT 10
    """).fetchall()

    print("=== TOP 10 REKAP GOLD (GRAIN: TANGGAL x CABANG x AKAD x JENIS_TRX x SERVICE) ===")
    for row in preview:
        print(f"Cabang: {row[0]} | Akad: {row[1]:<11} | Jumlah Trx: {row[2]:<3} | Total Nominal: Rp {row[3]:,.2f}")

    return len(preview)


def generate_gold_chart():
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    con = _get_duckdb_s3_conn()
    gold_path = "s3://lakehouse/gold/rekap_akad_cabang.parquet"

    by_akad = con.execute(f"""
        SELECT jenis_akad, SUM(jumlah_transaksi) AS total_trx, ROUND(SUM(total_nominal) / 1000000.0, 2) AS total_juta
        FROM read_parquet('{gold_path}')
        GROUP BY 1
        ORDER BY total_juta DESC
    """).fetchall()

    by_service = con.execute(f"""
        SELECT source_service, SUM(jumlah_transaksi) AS total_trx, ROUND(SUM(total_nominal) / 1000000.0, 2) AS total_juta
        FROM read_parquet('{gold_path}')
        GROUP BY 1
        ORDER BY total_juta DESC
    """).fetchall()

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12, 5))

    akad_labels = [r[0].capitalize() for r in by_akad]
    akad_vals = [r[2] for r in by_akad]
    bars1 = ax1.bar(akad_labels, akad_vals, color="#1b6ca8")
    ax1.set_title("Total Nominal per Akad Syariah")
    ax1.set_ylabel("Total Nominal (Juta Rp)")
    ax1.grid(axis="y", linestyle="--", alpha=0.5)
    for bar in bars1:
        yval = bar.get_height()
        ax1.text(bar.get_x() + bar.get_width() / 2, yval + 0.2, f"{yval:.2f} jt", ha="center", va="bottom", fontsize=9)

    srv_labels = [r[0] for r in by_service]
    srv_vals = [r[2] for r in by_service]
    bars2 = ax2.bar(srv_labels, srv_vals, color="#2a9d8f")
    ax2.set_title("Total Nominal per Microservice Sister")
    ax2.set_ylabel("Total Nominal (Juta Rp)")
    ax2.grid(axis="y", linestyle="--", alpha=0.5)
    for bar in bars2:
        yval = bar.get_height()
        ax2.text(bar.get_x() + bar.get_width() / 2, yval + 0.2, f"{yval:.2f} jt", ha="center", va="bottom", fontsize=9)

    plt.suptitle("Output Gold Lakehouse: Integrasi Microservices Perbankan Syariah", fontsize=13, fontweight="bold")
    plt.tight_layout()

    out_path = os.path.join(os.path.dirname(__file__), "gold_output_chart.png")
    plt.savefig(out_path, dpi=150)
    plt.close(fig)
    print(f"[GOLD CHART] Grafik analitik berhasil disimpan ke {out_path}")
    return out_path
