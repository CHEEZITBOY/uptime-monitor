# Distributed Uptime Monitor

A production-grade URL monitoring system built with Python, Redis, PostgreSQL
(TimescaleDB), and FastAPI. Checks URLs concurrently, stores history, and
surfaces results via a live dashboard.

## Architecture

```
Producer ──► queue:checks (Redis)
                  │
                  ▼
Worker (async) ──► queue:processing (Redis)
                  │              │
                  ▼              ▼
            stats:{url}    queue:alerts
            (Redis Hash)        │
                                ▼
                          (alert cooldown
                           via SETEX key)
                  │
                  ▼
           Batch Writer
                  │
                  ▼
           url_checks (TimescaleDB)
                  │
                  ▼
        FastAPI Dashboard / Grafana
```

**Components:**

- **Producer** — Enqueues check jobs for every configured URL on a 60s interval
- **Worker** — Async pool (httpx + asyncio) that performs HTTP checks and writes
  results to Redis hashes; uses `LMOVE` for at-least-once delivery
- **Janitor** — Watchdog that recovers orphaned jobs from `queue:processing`
  using heartbeat expiry, not wall-clock timeouts
- **Batch Writer** — Flushes Redis stats to TimescaleDB every 60s via bulk insert
- **Dashboard** — FastAPI + HTMX frontend; reads from Redis for current state

## Reliability Guarantees

| Risk | Mitigation |
|---|---|
| Worker crash mid-job | `LMOVE` to processing queue; janitor recovers on heartbeat expiry |
| Slow vs stale job | Per-job heartbeat key with TTL — not wall-clock timeout |
| Alert spam | `SETEX` cooldown key per URL (5 min default) |
| DB write pressure | Batch writer decouples workers from Postgres availability |
| Worker overload | `asyncio.Semaphore` caps concurrent tasks per worker instance |

## Quick Start

```bash
# Start the full stack
docker compose up --build

# Scale workers
docker compose up --scale worker=5

# Dashboard
open http://localhost:8000

# Grafana
open http://localhost:3000
# Default credentials: admin / admin
```

## Configuration

| Env Var | Default | Description |
|---|---|---|
| `REDIS_HOST` | `localhost` | Redis hostname |
| `PG_DSN` | see compose | PostgreSQL connection string |
| `CHECK_INTERVAL` | `60` | Seconds between check rounds |
| `CONCURRENCY_LIMIT` | `10` | Max concurrent checks per worker |
| `ALERT_COOLDOWN` | `300` | Seconds between repeat alerts per URL |
| `JANITOR_INTERVAL` | `10` | Seconds between orphan scans |
| `BATCH_INTERVAL` | `60` | Seconds between Postgres flushes |

## API Endpoints

| Method | Path | Description |
|---|---|---|
| `GET` | `/` | HTML dashboard |
| `GET` | `/status` | Queue depths (JSON) |
| `GET` | `/urls` | Per-URL stats (JSON) |
| `GET` | `/alerts?limit=10` | Recent alerts (JSON) |
| `POST` | `/urls` | Add a URL to monitor |
| `DELETE` | `/urls` | Remove a URL |

### Add a URL dynamically

```bash
curl -X POST http://localhost:8000/urls \
  -H "Content-Type: application/json" \
  -d '{"url": "https://example.com"}'
```

## Grafana Setup

1. Add a PostgreSQL datasource pointing to `localhost:5432`, database `monitor`,
   user `monitor`, password `password`
2. Use the `url_hourly` continuous aggregate for uptime % panels
3. Use `url_checks` directly for latency graphs

Example uptime query:
```sql
SELECT bucket AS time, url, uptime_pct
FROM url_hourly
WHERE url = '$url'
  AND bucket > now() - INTERVAL '24 hours'
ORDER BY bucket;
```

## Project Structure

```
.
├── producer.py              # Schedules check jobs into Redis
├── worker.py                # Async HTTP checker with heartbeat
├── janitor.py               # Orphan job recovery watchdog
├── batch_writer.py          # Redis → TimescaleDB flush
├── dashboard.py             # FastAPI app + HTMX endpoints
├── schema.sql               # TimescaleDB schema + continuous aggregates
├── templates/
│   ├── index.html           # Main dashboard page
│   └── partials/
│       └── table.html       # HTMX-refreshed URL status table
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
└── README.md
```
