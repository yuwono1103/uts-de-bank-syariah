import os
import duckdb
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
    silver_df = con.execute(
        f"""
        SELECT trx_id, nasabah_hash, rekening_hash, cabang_id,
               jenis_transaksi, jenis_akad, nominal, waktu_trx, _source
        FROM read_parquet('s3://{bucket}/silver/transaksi/transaksi_clean.parquet')
        ORDER BY waktu_trx DESC
        LIMIT 25
        """
    ).df()
    return gold_df, silver_df


st.title("🏦 Dashboard Analitik Data Lakehouse — Perbankan Syariah")
st.caption(
    "Sumber Data: MinIO Gold Layer (`rekap_akad_cabang.parquet`) | Arsitektur Medallion (Bronze → Silver → Gold)"
)

with st.sidebar:
    st.header("Filter Analitik")
    if st.button("🔄 Refresh Data dari MinIO", use_container_width=True):
        st.cache_data.clear()
        st.rerun()

try:
    gold_df, silver_df = load_lakehouse_data()
except Exception as exc:
    st.error(
        f"Gagal terhubung ke MinIO atau tabel Gold belum tersedia. Pastikan MinIO berjalan dan DAG Airflow sudah dieksekusi.\n\nDetail: `{exc}`"
    )
    st.stop()

if gold_df.empty:
    st.warning("Tabel Gold masih kosong. Jalankan DAG `bank_syariah_uts` di Airflow terlebih dahulu.")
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

# KPI Metrics
total_nominal = filtered["total_nominal"].sum()
total_trx = int(filtered["jumlah_transaksi"].sum())
avg_nominal = total_nominal / total_trx if total_trx > 0 else 0.0
top_cabang = (
    filtered.groupby("cabang_id")["total_nominal"].sum().idxmax()
)
top_akad = (
    filtered.groupby("jenis_akad")["total_nominal"].sum().idxmax().capitalize()
)

c1, c2, c3, c4, c5 = st.columns(5)
c1.metric("Total Nominal Transaksi", f"Rp {total_nominal:,.0f}")
c2.metric("Volume Transaksi", f"{total_trx:,} trx")
c3.metric("Rata-rata per Transaksi", f"Rp {avg_nominal:,.0f}")
c4.metric("Cabang Tertinggi", top_cabang)
c5.metric("Akad Tertinggi", top_akad)

st.divider()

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
        title="Total Nominal Transaksi per Akad Syariah (Rp)",
        labels={"jenis_akad_label": "Jenis Akad", "total_nominal": "Total Nominal (Rp)"},
    )
    fig_akad.update_layout(showlegend=False)
    st.plotly_chart(fig_akad, use_container_width=True)

with col_right:
    cbg_agg = (
        filtered.groupby("cabang_id", as_index=False)
        .agg(total_nominal=("total_nominal", "sum"), jumlah_transaksi=("jumlah_transaksi", "sum"))
        .sort_values("total_nominal", ascending=False)
    )
    fig_cbg = px.bar(
        cbg_agg,
        x="cabang_id",
        y="total_nominal",
        text_auto=".3s",
        color="cabang_id",
        title="Total Nominal Transaksi per Kantor Cabang (Rp)",
        labels={"cabang_id": "Kode Cabang", "total_nominal": "Total Nominal (Rp)"},
    )
    fig_cbg.update_layout(showlegend=False)
    st.plotly_chart(fig_cbg, use_container_width=True)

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
    matrix_agg = (
        filtered.groupby(["cabang_id", "jenis_akad"], as_index=False)
        .agg(total_nominal=("total_nominal", "sum"))
    )
    fig_stack = px.bar(
        matrix_agg,
        x="cabang_id",
        y="total_nominal",
        color="jenis_akad",
        title="Komposisi Akad Syariah pada Setiap Cabang",
        labels={"cabang_id": "Cabang", "total_nominal": "Total Nominal (Rp)", "jenis_akad": "Akad"},
    )
    st.plotly_chart(fig_stack, use_container_width=True)

tab_gold, tab_silver = st.tabs(["📊 Tabel Rekap Gold", "🔒 Audit Masking PII (Lapisan Silver)"])

with tab_gold:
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

with tab_silver:
    st.info(
        "Identitas sensitif nasabah (`nasabah_id` & `rekening_id`) telah di-masking menggunakan hash MD5 pada lapisan Silver."
    )
    st.dataframe(silver_df, use_container_width=True, hide_index=True)
