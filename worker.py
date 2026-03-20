import asyncio
import httpx
import redis.asyncio as redis
import json
import time
import os

REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
CONCURRENCY_LIMIT = int(os.getenv("CONCURRENCY_LIMIT", "10"))
ALERT_COOLDOWN = int(os.getenv("ALERT_COOLDOWN", "300"))

done = False


async def should_alert(r_client, url: str) -> bool:
    key = f"alerted:{url}"
    if await r_client.exists(key):
        return False
    await r_client.setex(key, ALERT_COOLDOWN, "1")
    return True


async def process_job(job_str: str, r_client, http_client):
    job = json.loads(job_str)
    url = job["url"]
    job_id = job.get("job_id", "unknown")
    heartbeat_key = f"heartbeat:{job_id}"

    # Register heartbeat — worker is alive
    await r_client.setex(heartbeat_key, 30, "alive")

    try:
        start = time.time()
        resp = await http_client.get(url, timeout=10.0)
        latency = time.time() - start

        stats = {
            "last_status": resp.status_code,
            "latency": round(latency, 3),
            "last_checked": time.time(),
            "error": ""
        }
        await r_client.hset(f"stats:{url}", mapping=stats)

        if resp.status_code >= 400:
            raise ValueError(f"HTTP {resp.status_code}")

        print(f"  ✅ {url} — {resp.status_code} ({latency:.2f}s)")

    except Exception as e:
        print(f"  ❌ {url} — {e}")
        stats = {
            "last_status": 0,
            "latency": 0,
            "last_checked": time.time(),
            "error": str(e)
        }
        await r_client.hset(f"stats:{url}", mapping=stats)

        if await should_alert(r_client, url):
            alert = json.dumps({"url": url, "error": str(e), "at": time.time()})
            await r_client.lpush("queue:alerts", alert)
            print(f"  🚨 Alert queued for {url}")

    finally:
        await r_client.delete(heartbeat_key)
        await r_client.lrem("queue:processing", 1, job_str)


async def worker_loop():
    r = redis.Redis(host=REDIS_HOST, port=6379, decode_responses=True)
    semaphore = asyncio.Semaphore(CONCURRENCY_LIMIT)

    async def bounded_job(job_str):
        async with semaphore:
            await process_job(job_str, r, http_client)

    async with httpx.AsyncClient() as http_client:
        print(f"Async worker started (concurrency limit: {CONCURRENCY_LIMIT})...")
        while True:
            if semaphore._value > 0:
                job = await r.lmove("queue:checks", "queue:processing", "LEFT", "RIGHT")
                if job:
                    asyncio.create_task(bounded_job(job))
                else:
                    await asyncio.sleep(1)
            else:
                await asyncio.sleep(0.1)


if __name__ == "__main__":
    asyncio.run(worker_loop())
