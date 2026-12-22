# Async Transaction & Invoice Reconciliation Engine

Compares a list of orders with a list of payments and shows what does not add up: missing records, wrong amounts, and duplicates.

**[Try the live demo](https://async-recon.ehrdev.my.id)** · [API docs](https://async-recon.ehrdev.my.id/docs)

![Reconciliation console after a finished run, with result counts and the discrepancy table](docs/console.webp)

## The problem

Finance teams regularly check orders in a CRM or ERP against payments from a gateway or bank. If an API does that work inside a single request, a large file can block other users, time out, or be processed twice when someone retries.

## How it works

| Need | What the service does |
|---|---|
| Large files should not block other users | Accepts the job right away (`202 Accepted`) and works through it in small chunks in the background |
| A retry should not create a second job | Enforces a unique `idempotency_key` in the database |
| Users want to see progress | Streams live progress to the browser with Server-Sent Events |
| Reports can be large | Streams the CSV export instead of building it in memory |

Built with Python, FastAPI, Pydantic v2 and async SQLAlchemy 2.0. It runs on SQLite with no setup, or on PostgreSQL 16 with Docker Compose.

## Architecture

```
Client / Console (/)
   │
   ├── POST /api/v1/reconciliations (JSON) ──┐
   ├── POST /api/v1/reconciliations/upload ──┼──► FastAPI + Pydantic v2
   └── POST /api/v1/demo/generate ───────────┘      │ (DB idempotency_key check)
                                                    ▼
                                            202 Accepted (job_id)
                                                    │
                                                    ▼
                                        asyncio.Queue + Semaphore(N)
                                                    │
                                                    ▼
                                        Chunked Reconciler (yields per chunk)
                                                    │
                                    ┌───────────────┴───────────────┐
                                    ▼                               ▼
                        SQLAlchemy 2.0 Async ORM           SSE Subscribers (/stream)
                        (SQLite / PostgreSQL 16)
```

## Quickstart

### 1. Local (Zero-Config SQLite)

```bash
python -m venv .venv
# Windows: .venv\Scripts\activate
# Linux/macOS: source .venv/bin/activate
pip install -e ".[dev]"

uvicorn app.main:app --reload
```

### 2. Docker Compose (FastAPI + PostgreSQL 16)

```bash
docker compose up --build
```

## Try it in 2 minutes

Use the [live demo](https://async-recon.ehrdev.my.id), or `http://localhost:8000` if you run it locally.

1. Click **Run 5,000-Row Demo**. It creates sample orders and payments with mistakes added on purpose.
2. Watch the progress bar, then filter the results by type.
3. Click **Download CSV Report** to export them.

## Quality Gates & Benchmark

Run lint, type-checking, tests, and the reproducible benchmark:

```bash
ruff check .
mypy app tests
pytest -v
python -m scripts.benchmark
```

### Observed Results (Local Python 3.12.10, Windows)

- **Tests:** `5 passed in 1.69s` (`pytest -v`)
- **Benchmark (`python -m scripts.benchmark`):**
  - Dataset size: `10,000` source records
  - Sync naive baseline: `2.51 ms` (`3,986,287 rows/sec`)
  - Chunked async engine: `9.31 ms` (`1,074,379 rows/sec`)
  - Event-loop `GET /health` during `20,000`-row background job (`387` probes): **`p50=1.02 ms`, `p95=1.74 ms`**

The chunked engine is slower than a plain loop on purpose. It pauses between chunks so the API keeps answering other requests while a job runs.

See [docs/ARCHITECTURE_TRADEOFFS.md](docs/ARCHITECTURE_TRADEOFFS.md) for detailed engineering trade-offs.
