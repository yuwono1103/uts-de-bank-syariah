import asyncio
import json
import os
import random
import uuid
from datetime import datetime, timezone
import nats


async def publish_events(jumlah: int = 200, tgl: str = "2026-11-30"):
    nats_url = os.getenv("NATS_URL", "nats://nats:4222")
    nc = await nats.connect(nats_url)
    js = nc.jetstream()

    try:
        await js.add_stream(name="BANK", subjects=["bank.>"])
    except Exception:
        pass

    rng = random.Random(20261130)
    akad_list = ["murabahah", "musyarakah", "mudharabah", "ijarah", "wadiah"]
    cabang_list = ["CBG-01", "CBG-02", "CBG-03", "CBG-04", "CBG-05"]
    jenis_trx_list = ["setor_tunai", "tarik_tunai", "transfer", "pembiayaan"]

    for i in range(1, jumlah + 1):
        event_id = str(uuid.uuid4())
        payload = {
            "event_id": event_id,
            "event_type": "bank.transaksi.dibuat",
            "trx_id": f"TRX-{tgl.replace('-', '')}-{i:05d}",
            "nasabah_id": f"NSB-{rng.randint(1, 200):04d}",
            "rekening_id": f"REK-{rng.randint(1, 300):04d}",
            "cabang_id": rng.choice(cabang_list),
            "jenis_transaksi": rng.choice(jenis_trx_list),
            "jenis_akad": rng.choice(akad_list),
            "nominal": round(rng.uniform(50000, 10000000), 2),
            "waktu_trx": f"{tgl} {rng.randint(8, 16):02d}:{rng.randint(0, 59):02d}:{rng.randint(0, 59):02d}",
            "occurred_at": datetime.now(timezone.utc).isoformat(),
        }
        await js.publish(
            "bank.transaksi.dibuat",
            json.dumps(payload).encode("utf-8"),
            headers={"Nats-Msg-Id": event_id},
        )

    info = await js.stream_info("BANK")
    print(f"[PRODUCER SISTER] Sukses kirim {jumlah} event ke NATS JetStream (Stream: BANK, Total Pesan: {info.state.messages})")
    await nc.drain()


if __name__ == "__main__":
    asyncio.run(publish_events())
