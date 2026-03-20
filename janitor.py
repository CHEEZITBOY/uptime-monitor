import redis
import json
import time
import os

REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
JANITOR_INTERVAL = int(os.getenv("JANITOR_INTERVAL", "10"))

r = redis.Redis(host=REDIS_HOST, port=6379, decode_responses=True)


def run_janitor():
    print("Janitor started — scanning for orphaned jobs every "
          f"{JANITOR_INTERVAL}s...")
    while True:
        jobs = r.lrange("queue:processing", 0, -1)
        recovered = 0

        for job_str in jobs:
            try:
                job = json.loads(job_str)
            except json.JSONDecodeError:
                continue

            job_id = job.get("job_id")
            if not job_id:
                continue

            heartbeat_key = f"heartbeat:{job_id}"

            # No heartbeat = worker died or job never started
            if not r.exists(heartbeat_key):
                print(f"  ⚠️  Recovering orphaned job: {job.get('url', 'unknown')}")
                pipe = r.pipeline()
                pipe.lrem("queue:processing", 1, job_str)
                pipe.lpush("queue:checks", job_str)
                pipe.execute()
                recovered += 1

        if recovered:
            print(f"  Recovered {recovered} job(s)")

        time.sleep(JANITOR_INTERVAL)


if __name__ == "__main__":
    run_janitor()
