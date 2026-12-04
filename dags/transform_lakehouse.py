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
                TRIM(trx_id) AS trx_id,
                'NSB-' || SUBSTR(MD5(TRIM(nasabah_id)), 1, 8) AS nasabah_hash,
                'REK-' || SUBSTR(MD5(TRIM(rekening_id)), 1, 8) AS rekening_hash,
                UPPER(TRIM(cabang_id)) AS cabang_id,
                LOWER(TRIM(jenis_transaksi)) AS jenis_transaksi,
                LOWER(TRIM(jenis_akad)) AS jenis_akad,
                CAST(nominal AS DOUBLE) AS nominal,
                CAST(waktu_trx AS TIMESTAMP) AS waktu_trx,
                CAST(waktu_trx AS DATE) AS tanggal_trx,
                _ingested_at,
                _source,
                ROW_NUMBER() OVER (
                    PARTITION BY TRIM(trx_id)
                    ORDER BY TRY_CAST(occurred_at AS TIMESTAMP) DESC NULLS LAST
                ) AS rn
            FROM read_parquet('{bronze_path}', hive_partitioning=true, union_by_name=true)
            WHERE trx_id IS NOT NULL
        )
        SELECT
            trx_id,
            nasabah_hash,
            rekening_hash,
            cabang_id,
            jenis_transaksi,
            jenis_akad,
            nominal,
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
    print(f"[SILVER] Berhasil menulis {total} baris bersih & terdeduplikasi ke {silver_path}")
    return total


def run_data_quality_checks():
    con = _get_duckdb_s3_conn()
    silver_path = "s3://lakehouse/silver/transaksi/transaksi_clean.parquet"

    stats = con.execute(f"""
        SELECT
            COUNT(*) AS total_rows,
            COUNT(DISTINCT trx_id) AS distinct_trx,
            COUNT(*) FILTER (WHERE nominal IS NULL OR nominal <= 0) AS invalid_nominal,
            COUNT(*) FILTER (
                WHERE jenis_akad IS NULL
                   OR jenis_akad NOT IN ('murabahah', 'musyarakah', 'mudharabah', 'ijarah', 'wadiah')
            ) AS invalid_akad
        FROM read_parquet('{silver_path}')
    """).fetchone()

    total_rows, distinct_trx, invalid_nominal, invalid_akad = stats

    checks = [
        ("DQ-1: Tabel Silver tidak kosong", total_rows > 0, f"total_rows={total_rows}"),
        ("DQ-2: Tidak ada duplikat trx_id", total_rows == distinct_trx, f"total={total_rows}, distinct={distinct_trx}"),
        ("DQ-3: Semua nominal transaksi > 0", invalid_nominal == 0, f"invalid_nominal={invalid_nominal}"),
        ("DQ-4: Jenis akad syariah valid", invalid_akad == 0, f"invalid_akad={invalid_akad}"),
    ]

    print("=== HASIL DATA QUALITY GATE (SILVER) ===")
    failed = []
    for name, passed, detail in checks:
        status = "PASS" if passed else "FAIL"
        print(f"[{status}] {name} -> {detail}")
        if not passed:
            failed.append(name)

    if failed:
        raise ValueError(f"Data Quality Gate gagal pada aturan: {', '.join(failed)}")

    return {"total_rows": total_rows, "status": "ALL_PASSED"}


def run_silver_to_gold():
    con = _get_duckdb_s3_conn()
    silver_path = "s3://lakehouse/silver/transaksi/transaksi_clean.parquet"
    gold_path = "s3://lakehouse/gold/rekap_akad_cabang.parquet"

    query = f"""
    COPY (
        SELECT
            tanggal_trx,
            cabang_id,
            jenis_akad,
            jenis_transaksi,
            COUNT(*) AS jumlah_transaksi,
            ROUND(SUM(nominal), 2) AS total_nominal,
            ROUND(AVG(nominal), 2) AS rata_rata_nominal
        FROM read_parquet('{silver_path}')
        GROUP BY 1, 2, 3, 4
        ORDER BY tanggal_trx, cabang_id, total_nominal DESC
    ) TO '{gold_path}' (FORMAT PARQUET);
    """
    con.execute(query)

    preview = con.execute(f"""
        SELECT cabang_id, jenis_akad, SUM(jumlah_transaksi) AS total_trx, ROUND(SUM(total_nominal), 2) AS sum_nominal
        FROM read_parquet('{gold_path}')
        GROUP BY 1, 2
        ORDER BY sum_nominal DESC
        LIMIT 10
    """).fetchall()

    print("=== TOP 10 REKAP TRANSAKSI GOLD (CABANG & AKAD) ===")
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

    by_cabang = con.execute(f"""
        SELECT cabang_id, SUM(jumlah_transaksi) AS total_trx, ROUND(SUM(total_nominal) / 1000000.0, 2) AS total_juta
        FROM read_parquet('{gold_path}')
        GROUP BY 1
        ORDER BY total_juta DESC
    """).fetchall()

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12, 5))

    akad_labels = [r[0].capitalize() for r in by_akad]
    akad_vals = [r[2] for r in by_akad]
    bars1 = ax1.bar(akad_labels, akad_vals, color="#1b6ca8")
    ax1.set_title("Total Nominal Transaksi per Akad Syariah")
    ax1.set_ylabel("Total Nominal (Juta Rp)")
    ax1.grid(axis="y", linestyle="--", alpha=0.5)
    for bar in bars1:
        yval = bar.get_height()
        ax1.text(bar.get_x() + bar.get_width() / 2, yval + 1, f"{yval:.1f} jt", ha="center", va="bottom", fontsize=9)

    cbg_labels = [r[0] for r in by_cabang]
    cbg_vals = [r[2] for r in by_cabang]
    bars2 = ax2.bar(cbg_labels, cbg_vals, color="#2a9d8f")
    ax2.set_title("Total Nominal Transaksi per Cabang")
    ax2.set_ylabel("Total Nominal (Juta Rp)")
    ax2.grid(axis="y", linestyle="--", alpha=0.5)
    for bar in bars2:
        yval = bar.get_height()
        ax2.text(bar.get_x() + bar.get_width() / 2, yval + 1, f"{yval:.1f} jt", ha="center", va="bottom", fontsize=9)

    plt.suptitle("Output Gold Lakehouse: Rekapitulasi Transaksi Perbankan Syariah", fontsize=13, fontweight="bold")
    plt.tight_layout()

    out_path = os.path.join(os.path.dirname(__file__), "gold_output_chart.png")
    plt.savefig(out_path, dpi=150)
    plt.close(fig)
    print(f"[GOLD CHART] Grafik analitik berhasil disimpan ke {out_path}")
    return out_path
