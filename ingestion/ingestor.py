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


async def consume_to_bronze():
    nats_url = os.getenv("NATS_URL", "nats://nats:4222")
    bucket = os.getenv("LAKEHOUSE_BUCKET", "lakehouse")

    s3 = _get_s3()
    try:
        s3.head_bucket(Bucket=bucket)
    except ClientError:
        s3.create_bucket(Bucket=bucket)

    nc = await nats.connect(nats_url)
    js = nc.jetstream()
    psub = await js.pull_subscribe("bank.transaksi.dibuat", durable="bronze_ingestor")

    try:
        msgs = await psub.fetch(batch=500, timeout=3)
    except Exception:
        print("[INGESTOR] Tidak ada pesan baru di NATS.")
        await nc.drain()
        return

    ingested_at = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    batch_id = f"batch_{uuid.uuid4().hex[:8]}"
    rows = []

    for msg in msgs:
        data = json.loads(msg.data.decode("utf-8"))
        data["_ingested_at"] = ingested_at
        data["_source"] = "nats:bank.transaksi.dibuat"
        data["_batch_id"] = batch_id
        rows.append(data)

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
    asyncio.run(consume_to_bronze())
