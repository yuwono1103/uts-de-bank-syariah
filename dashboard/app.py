import os
import duckdb
import numpy as np
import pandas as pd
import plotly.express as px
import streamlit as st

st.set_page_config(
    page_title="Dashboard Lakehouse — Perbankan Syariah",
    page_icon="🏦",
    layout="wide",
)


def get_duckdb_conn():
    endpoint = (
        os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
        .replace("http://", "")
        .replace("https://", "")
    )
    user = os.getenv("MINIO_ROOT_USER", "minioadmin")
    password = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin")

    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(f"SET s3_endpoint='{endpoint}';")
    con.execute(f"SET s3_access_key_id='{user}';")
    con.execute(f"SET s3_secret_access_key='{password}';")
    con.execute("SET s3_use_ssl=false;")
    con.execute("SET s3_url_style='path';")
    return con


@st.cache_data(ttl=15)
def load_lakehouse_data():
    bucket = os.getenv("LAKEHOUSE_BUCKET", "lakehouse")
    con = get_duckdb_conn()
    gold_df = con.execute(
        f"SELECT * FROM read_parquet('s3://{bucket}/gold/rekap_akad_cabang.parquet')"
    ).df()
    nasabah_df = con.execute(
        f"SELECT * FROM read_parquet('s3://{bucket}/gold/profil_nasabah_gold.parquet')"
    ).df()
    silver_df = con.execute(
        f"""
        SELECT trx_id, nasabah_hash, nomor_rekening_masked, cabang_id,
               jenis_transaksi, jenis_akad, nominal, saldo_akhir,
               source_service, trace_id, waktu_trx
        FROM read_parquet('s3://{bucket}/silver/transaksi/transaksi_clean.parquet')
        ORDER BY waktu_trx DESC
        LIMIT 100
        """
    ).df()
    return gold_df, nasabah_df, silver_df


st.title("🏦 Dashboard Analitik Data Lakehouse — Perbankan Syariah")
st.caption(
    "Integrasi Real-Time Microservices Sister → NATS JetStream → MinIO (Bronze-Silver-Gold) → DuckDB & ML Anomaly Detection"
)

with st.sidebar:
    st.header("Filter Analitik")
    if st.button("🔄 Refresh Data dari MinIO", use_container_width=True):
        st.cache_data.clear()
        st.rerun()

try:
    gold_df, nasabah_df, silver_df = load_lakehouse_data()
except Exception as exc:
    st.error(
        f"Gagal terhubung ke MinIO atau tabel Gold belum tersedia. Pastikan MinIO (Node B) berjalan dan DAG Airflow (Node C) sudah dieksekusi.\n\nDetail: `{exc}`"
    )
    st.stop()

if gold_df.empty:
    st.warning("Tabel Gold masih kosong. Lakukan transaksi di aplikasi Sister lalu jalankan DAG `bank_syariah_uts` di Airflow.")
    st.stop()

with st.sidebar:
    cabang_opts = sorted(gold_df["cabang_id"].unique().tolist())
    akad_opts = sorted(gold_df["jenis_akad"].unique().tolist())
    jenis_opts = sorted(gold_df["jenis_transaksi"].unique().tolist())

    sel_cabang = st.multiselect("Kode Cabang", cabang_opts, default=cabang_opts)
    sel_akad = st.multiselect("Jenis Akad Syariah", akad_opts, default=akad_opts)
    sel_jenis = st.multiselect("Jenis Transaksi", jenis_opts, default=jenis_opts)

filtered = gold_df[
    gold_df["cabang_id"].isin(sel_cabang)
    & gold_df["jenis_akad"].isin(sel_akad)
    & gold_df["jenis_transaksi"].isin(sel_jenis)
]

if filtered.empty:
    st.warning("Tidak ada data yang cocok dengan kombinasi filter yang dipilih.")
    st.stop()

# KPI Utama
total_nominal = filtered["total_nominal"].sum()
total_trx = int(filtered["jumlah_transaksi"].sum())
avg_nominal = total_nominal / total_trx if total_trx > 0 else 0.0
top_akad = filtered.groupby("jenis_akad")["total_nominal"].sum().idxmax().capitalize()
top_service = filtered.groupby("source_service")["total_nominal"].sum().idxmax()

c1, c2, c3, c4, c5 = st.columns(5)
c1.metric("Total Nominal Transaksi", f"Rp {total_nominal:,.0f}")
c2.metric("Volume Transaksi", f"{total_trx:,} trx")
c3.metric("Rata-rata per Transaksi", f"Rp {avg_nominal:,.0f}")
c4.metric("Akad Tertinggi", top_akad)
c5.metric("Service Dominan", top_service)

st.divider()

# Pertanyaan Bisnis 1 & 2
st.subheader("📈 Jawaban Pertanyaan Bisnis 1 & 2: Volume Harian, Kinerja Akad & Sebaran Cabang")
col_left, col_right = st.columns(2)

with col_left:
    akad_agg = (
        filtered.groupby("jenis_akad", as_index=False)
        .agg(total_nominal=("total_nominal", "sum"), jumlah_transaksi=("jumlah_transaksi", "sum"))
        .sort_values("total_nominal", ascending=False)
    )
    akad_agg["jenis_akad_label"] = akad_agg["jenis_akad"].str.capitalize()
    fig_akad = px.bar(
        akad_agg,
        x="jenis_akad_label",
        y="total_nominal",
        text_auto=".3s",
        color="jenis_akad_label",
        title="Q1: Total Nominal Transaksi per Akad Syariah (Rp)",
        labels={"jenis_akad_label": "Jenis Akad", "total_nominal": "Total Nominal (Rp)"},
    )
    fig_akad.update_layout(showlegend=False)
    st.plotly_chart(fig_akad, use_container_width=True)

with col_right:
    daily_agg = (
        filtered.groupby(["tanggal_trx", "jenis_transaksi"], as_index=False)
        .agg(total_nominal=("total_nominal", "sum"), jumlah_transaksi=("jumlah_transaksi", "sum"))
        .sort_values("tanggal_trx")
    )
    fig_daily = px.bar(
        daily_agg,
        x="tanggal_trx",
        y="total_nominal",
        color="jenis_transaksi",
        title="Q2: Volume & Nilai Transaksi Harian per Jenis Transaksi",
        labels={"tanggal_trx": "Tanggal Transaksi", "total_nominal": "Total Nominal (Rp)", "jenis_transaksi": "Jenis Transaksi"},
    )
    st.plotly_chart(fig_daily, use_container_width=True)

# Pertanyaan Bisnis 3
st.subheader("🔍 Jawaban Pertanyaan Bisnis 3: Kontribusi Microservice Sister & Jenis Aktivitas")
col_b1, col_b2 = st.columns(2)

with col_b1:
    jenis_agg = (
        filtered.groupby("jenis_transaksi", as_index=False)
        .agg(total_nominal=("total_nominal", "sum"), jumlah_transaksi=("jumlah_transaksi", "sum"))
    )
    fig_pie = px.pie(
        jenis_agg,
        names="jenis_transaksi",
        values="total_nominal",
        hole=0.45,
        title="Proporsi Nominal per Jenis Transaksi",
    )
    st.plotly_chart(fig_pie, use_container_width=True)

with col_b2:
    srv_agg = (
        filtered.groupby(["source_service", "jenis_akad"], as_index=False)
        .agg(total_nominal=("total_nominal", "sum"))
    )
    fig_stack = px.bar(
        srv_agg,
        x="source_service",
        y="total_nominal",
        color="jenis_akad",
        title="Kontribusi Event per Microservice (`transaction-service` vs `financing-service`)",
        labels={"source_service": "Microservice Sister", "total_nominal": "Total Nominal (Rp)", "jenis_akad": "Akad"},
    )
    st.plotly_chart(fig_stack, use_container_width=True)

tab_gold, tab_ml, tab_silver = st.tabs([
    "📊 Tabel Rekap Gold (Stated Grain)",
    "🤖 ML Anomaly / Fraud Detection (Extra Credit)",
    "🔒 Audit Masking PII & Traceability (Silver)",
])

with tab_gold:
    st.info("**Stated Grain Tabel Fakta Gold:** `1 baris = tanggal_trx × cabang_id × jenis_akad × jenis_transaksi × source_service`")
    st.dataframe(
        filtered.sort_values("total_nominal", ascending=False),
        use_container_width=True,
        hide_index=True,
    )
    st.download_button(
        "⬇️ Unduh Rekap Gold (CSV)",
        data=filtered.to_csv(index=False).encode("utf-8"),
        file_name="rekap_akad_cabang_gold.csv",
        mime="text/csv",
    )

with tab_ml:
    st.markdown("### Deteksi Anomali & Aktivitas Mencurigakan (Modified Z-Score / MAD pada Lapisan Gold & Silver)")
    z_thresh = st.slider("Ambang Batas Skor Anomali (Modified Z-Score)", min_value=1.5, max_value=5.0, value=2.5, step=0.1)

    ml_df = silver_df.copy()
    med = ml_df["nominal"].median()
    mad = np.median(np.abs(ml_df["nominal"] - med))
    if mad == 0:
        std = ml_df["nominal"].std()
        ml_df["anomaly_score"] = np.abs(ml_df["nominal"] - ml_df["nominal"].mean()) / (std if std > 0 else 1.0)
    else:
        ml_df["anomaly_score"] = 0.6745 * np.abs(ml_df["nominal"] - med) / mad

    ml_df["anomaly_score"] = ml_df["anomaly_score"].round(2)
    ml_df["status_risiko"] = np.where(ml_df["anomaly_score"] >= z_thresh, "🚨 ANOMALI TINGGI", "✅ NORMAL")

    anom_count = int((ml_df["anomaly_score"] >= z_thresh).sum())
    m1, m2, m3 = st.columns(3)
    m1.metric("Total Transaksi Dianalisis", f"{len(ml_df)} trx")
    m2.metric("Transaksi Terdeteksi Anomali", f"{anom_count} trx")
    m3.metric("Median Nominal Normal", f"Rp {med:,.0f}")

    fig_ml = px.scatter(
        ml_df,
        x="waktu_trx",
        y="nominal",
        color="status_risiko",
        size="nominal",
        hover_data=["trx_id", "nasabah_hash", "jenis_transaksi", "jenis_akad", "anomaly_score", "trace_id"],
        color_discrete_map={"🚨 ANOMALI TINGGI": "#e63946", "✅ NORMAL": "#2a9d8f"},
        title="Sebaran Skor Anomali Transaksi Nasabah",
    )
    st.plotly_chart(fig_ml, use_container_width=True)

    st.markdown("**Profil Agregat Nasabah (Gold Customer Dimension — Grain: `nasabah_hash`)**")
    st.dataframe(nasabah_df, use_container_width=True, hide_index=True)

with tab_silver:
    st.info(
        "Data pribadi (`nasabah_id`, `rekening_id`, dan `nomor_rekening`) telah di-masking pada lapisan Silver dengan tetap mempertahankan `trace_id` untuk audit end-to-end ke aplikasi Sister."
    )
    st.dataframe(silver_df, use_container_width=True, hide_index=True)
