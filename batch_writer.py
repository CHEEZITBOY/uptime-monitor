import asyncio
import asyncpg
import redis.asyncio as redis
import time
import os

REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
PG_DSN = os.getenv(
    "PG_DSN",
    "postgresql://monitor:password@postgres/monitor"
)
BATCH_INTERVAL = int(os.getenv("BATCH_INTERVAL", "60"))


async def flush_to_postgres():
    r = redis.Redis(host=REDIS_HOST, port=6379, decode_responses=True)
    pg = await asyncpg.connect(PG_DSN)

    print(f"Batch writer started — flushing every {BATCH_INTERVAL}s...")

    while True:
        await asyncio.sleep(BATCH_INTERVAL)

        keys = [k async for k in r.scan_iter("stats:*")]
        if not keys:
            print("  No stats keys found, skipping flush.")
            continue

        rows = []
        for key in keys:
            data = await r.hgetall(key)
            if not data:
                continue
            url = key.split(":", 1)[1]
            rows.append((
                float(data.get("last_checked", time.time())),
                url,
                int(data.get("last_status", 0)),
                float(data.get("latency", 0)) * 1000,  # to ms
                data.get("error") or None
            ))

        if rows:
            await pg.executemany("""
                INSERT INTO url_checks (time, url, status_code, latency_ms, error)
                VALUES (to_timestamp($1), $2, $3, $4, $5)
                ON CONFLICT DO NOTHING
            """, rows)
            print(f"  Flushed {len(rows)} record(s) to Postgres")


if __name__ == "__main__":
    asyncio.run(flush_to_postgres())
