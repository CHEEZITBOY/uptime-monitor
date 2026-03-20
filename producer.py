import redis
import json
import time
import os
import uuid

REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
CHECK_INTERVAL = int(os.getenv("CHECK_INTERVAL", "60"))

URLS = [
    "https://example.com",
    "https://github.com",
    "https://httpstat.us/200",
    "https://httpstat.us/503",  # simulates a down site
]

r = redis.Redis(host=REDIS_HOST, port=6379, decode_responses=True)


def schedule_checks():
    print(f"Producer started. Scheduling {len(URLS)} URLs every {CHECK_INTERVAL}s...")
    while True:
        for url in URLS:
            job = json.dumps({
                "job_id": str(uuid.uuid4()),
                "url": url,
                "scheduled_at": time.time()
            })
            r.lpush("queue:checks", job)
            print(f"  Queued: {url}")
        print(f"  Sleeping {CHECK_INTERVAL}s until next round...")
        time.sleep(CHECK_INTERVAL)


if __name__ == "__main__":
    schedule_checks()
