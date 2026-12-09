import argparse
import asyncio
import io
import json
import os
import uuid
from datetime import datetime, timezone

import boto3
from botocore.exceptions import ClientError
import nats
import pyarrow as pa
import pyarrow.parquet as pq


def _get_s3():
    return boto3.client(
        "s3",
        endpoint_url=os.getenv("MINIO_ENDPOINT", "http://minio:9000"),
        aws_access_key_id=os.getenv("MINIO_ROOT_USER", "minioadmin"),
        aws_secret_access_key=os.getenv("MINIO_ROOT_PASSWORD", "minioadmin"),
        region_name="us-east-1",
    )


def _normalize_event(raw: dict, ingested_at: str, batch_id: str) -> dict:
    waktu = str(raw.get("waktu_trx") or ingested_at)
    return {
        "trx_id": str(raw.get("trx_id") or ""),
        "nasabah_id": int(raw.get("nasabah_id") or 0),
        "rekening_id": int(raw.get("rekening_id") or 0),
        "nomor_rekening": str(raw.get("nomor_rekening") or ""),
        "cabang_id": str(raw.get("cabang_id") or "CBG-PUSAT"),
        "jenis_transaksi": str(raw.get("jenis_transaksi") or ""),
        "jenis_akad": str(raw.get("jenis_akad") or ""),
        "nominal": int(raw.get("nominal") or 0),
        "saldo_akhir": int(raw.get("saldo_akhir") or 0),
        "keterangan": str(raw.get("keterangan") or ""),
        "waktu_trx": waktu,
        "occurred_at": str(raw.get("occurred_at") or waktu),
        "trace_id": str(raw.get("trace_id") or ""),
        "request_id": str(raw.get("request_id") or ""),
        "source_service": str(raw.get("source_service") or "sister-service"),
        "_ingested_at": ingested_at,
        "_source": "nats:bank.transaksi.dibuat",
        "_batch_id": batch_id,
    }


async def inject_bad_event():
    nats_url = os.getenv("NATS_URL", "nats://100.73.190.30:4222")
    nc = await nats.connect(nats_url)
    js = nc.jetstream()
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    bad_payload = {
        "trx_id": f"TRX-SABOTASE-{uuid.uuid4().hex[:6].upper()}",
        "nasabah_id": 9999,
        "rekening_id": 9999,
        "nomor_rekening": "99990000999",
        "cabang_id": "CBG-SABOTASE",
        "jenis_transaksi": "SETOR_TUNAI",
        "jenis_akad": "Riba_Invalid",
        "nominal": -750000,
        "saldo_akhir": -750000,
        "keterangan": "Uji Sabotase Data Quality Gate",
        "waktu_trx": now_iso,
        "occurred_at": now_iso,
        "trace_id": f"trc-dq-test-{uuid.uuid4().hex[:6]}",
        "request_id": f"req-dq-test-{uuid.uuid4().hex[:6]}",
        "source_service": "dq-sabotage-injector",
    }
    await js.publish("bank.transaksi.dibuat", json.dumps(bad_payload).encode("utf-8"))
    print(f"[SABOTASE] Berhasil mengirim event cacat ke NATS: {bad_payload['trx_id']}")
    await nc.drain()


def clean_bad_batches():
    s3 = _get_s3()
    bucket = os.getenv("LAKEHOUSE_BUCKET", "lakehouse")
    resp = s3.list_objects_v2(Bucket=bucket, Prefix="bronze/transaksi/")
    deleted = 0
    for obj in resp.get("Contents", []):
        if "sabotase_" in obj["Key"]:
            s3.delete_object(Bucket=bucket, Key=obj["Key"])
            print(f"[CLEANUP] Menghapus file sabotase: s3://{bucket}/{obj['Key']}")
            deleted += 1
    print(f"[CLEANUP] Total file sabotase dihapus: {deleted}")


async def consume_to_bronze():
    nats_url = os.getenv("NATS_URL", "nats://100.73.190.30:4222")
    bucket = os.getenv("LAKEHOUSE_BUCKET", "lakehouse")

    s3 = _get_s3()
    try:
        s3.head_bucket(Bucket=bucket)
    except ClientError:
        s3.create_bucket(Bucket=bucket)

    nc = await nats.connect(nats_url)
    js = nc.jetstream()
    psub = await js.pull_subscribe("bank.transaksi.dibuat", durable="bronze_ingestor_uts_de")

    try:
        msgs = await psub.fetch(batch=500, timeout=3)
    except Exception:
        print("[INGESTOR] Tidak ada pesan baru di NATS.")
        await nc.drain()
        return

    ingested_at = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    has_sabotage = False
    rows = []

    for msg in msgs:
        raw = json.loads(msg.data.decode("utf-8"))
        if "SABOTASE" in str(raw.get("trx_id", "")):
            has_sabotage = True
        rows.append(_normalize_event(raw, ingested_at, ""))

    prefix = "sabotase" if has_sabotage else "batch"
    batch_id = f"{prefix}_{uuid.uuid4().hex[:8]}"
    for r in rows:
        r["_batch_id"] = batch_id

    tgl_partisi = rows[0]["waktu_trx"][:10]
    table = pa.Table.from_pylist(rows)
    buf = io.BytesIO()
    pq.write_table(table, buf)

    key = f"bronze/transaksi/tgl={tgl_partisi}/{batch_id}.parquet"
    s3.put_object(Bucket=bucket, Key=key, Body=buf.getvalue())

    for msg in msgs:
        await msg.ack()

    print(f"[INGESTOR] Sukses simpan {len(rows)} baris ke s3://{bucket}/{key} & ACK {len(msgs)} pesan NATS.")
    await nc.drain()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--inject-bad", action="store_true", help="Kirim 1 event cacat untuk demo DQ Gate")
    parser.add_argument("--clean-bad", action="store_true", help="Hapus file parquet sabotase di Bronze")
    args = parser.parse_args()

    if args.clean_bad:
        clean_bad_batches()
    elif args.inject_bad:
        asyncio.run(inject_bad_event())
        asyncio.run(consume_to_bronze())
    else:
        asyncio.run(consume_to_bronze())
