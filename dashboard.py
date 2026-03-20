from fastapi import FastAPI, Request, HTTPException
from fastapi.responses import HTMLResponse
from fastapi.templating import Jinja2Templates
from pydantic import BaseModel
import redis.asyncio as redis
import json
import os
import time

REDIS_HOST = os.getenv("REDIS_HOST", "localhost")

app = FastAPI(title="Uptime Monitor Dashboard")
templates = Jinja2Templates(directory="templates")

r = redis.Redis(host=REDIS_HOST, port=6379, decode_responses=True)


# ── HTML Routes ──────────────────────────────────────────────────────────────

@app.get("/", response_class=HTMLResponse)
async def index(request: Request):
    return templates.TemplateResponse("index.html", {"request": request})


@app.get("/table-partial", response_class=HTMLResponse)
async def table_partial(request: Request):
    stats = []
    async for key in r.scan_iter("stats:*"):
        data = await r.hgetall(key)
        url = key.split(":", 1)[1]
        status = int(data.get("last_status", 0))
        stats.append({
            "url": url,
            "status": status,
            "latency": float(data.get("latency", 0)),
            "last_checked": float(data.get("last_checked", 0)),
            "error": data.get("error", ""),
            "healthy": 200 <= status < 400
        })
    stats.sort(key=lambda x: x["url"])
    return templates.TemplateResponse(
        "partials/table.html",
        {"request": request, "stats": stats, "now": time.time()}
    )


# ── JSON API Routes ───────────────────────────────────────────────────────────

@app.get("/status")
async def get_queue_status():
    return {
        "queues": {
            "pending_checks": await r.llen("queue:checks"),
            "currently_processing": await r.llen("queue:processing"),
            "alert_backlog": await r.llen("queue:alerts"),
        }
    }


@app.get("/urls")
async def list_url_stats():
    stats = {}
    async for key in r.scan_iter("stats:*"):
        url = key.split(":", 1)[1]
        stats[url] = await r.hgetall(key)
    return stats


@app.get("/alerts")
async def get_recent_alerts(limit: int = 10):
    alerts = await r.lrange("queue:alerts", 0, limit - 1)
    return [json.loads(a) for a in alerts]


# ── Dynamic URL Management ────────────────────────────────────────────────────

class URLPayload(BaseModel):
    url: str


@app.post("/urls", status_code=201)
async def add_url(payload: URLPayload):
    url = payload.url.strip()
    if not url.startswith("http"):
        raise HTTPException(status_code=400, detail="URL must start with http/https")

    # Add to the producer's active set so it gets scheduled next round
    await r.sadd("url:active", url)

    # Also immediately queue a one-off check
    import uuid
    job = json.dumps({
        "job_id": str(uuid.uuid4()),
        "url": url,
        "scheduled_at": time.time()
    })
    await r.lpush("queue:checks", job)

    return {"status": "queued", "url": url}


@app.delete("/urls")
async def remove_url(payload: URLPayload):
    url = payload.url.strip()
    await r.srem("url:active", url)
    await r.delete(f"stats:{url}")
    return {"status": "removed", "url": url}
