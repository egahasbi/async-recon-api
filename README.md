# Async Transaction & Invoice Reconciliation Engine (`async-recon-api`)

A production-grade, Python-first **Async Transaction & Invoice Reconciliation Engine** built with **FastAPI**, **Pydantic v2**, **SQLAlchemy 2.0 (async)**, and a bounded `asyncio` background worker pipeline.

## Problem Statement

Financial teams routinely reconcile CRM/ERP orders against payment gateway settlements (Stripe, Adyen, bank statements). Naive synchronous batch endpoints block the web worker thread during large diffs, time out under load, risk duplicate processing on client retries, and buffer entire CSV exports in memory.

`async-recon-api` solves this with:
- **Immediate `202 Accepted` ingestion** (JSON or multipart CSV) with **DB-enforced `idempotency_key` deduplication**.
- **Bounded `asyncio` worker pool** (`asyncio.Semaphore`) with **chunked cooperative yielding** (`await asyncio.sleep(0)`) so `/health` and API traffic remain responsive.
- **Real-time Server-Sent Events (SSE)** progress streaming (`/stream`) and **streaming CSV export** (`/export.csv`).
- **Zero-config local startup** (`sqlite+aiosqlite`) and **production PostgreSQL 16** support via Docker Compose.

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

## Live Demo & Screenshots

- **Live Demo:** _Add deployed URL here (e.g. Render / Railway / Fly.io)_
- **Console UI (`/`):** _Add screenshot of the Reconciliation Console showing live SSE progress & discrepancy table_
- **Swagger UI (`/docs`):** _Add screenshot of OpenAPI endpoints_

## 2-Minute Interactive Demo

1. Open **`http://localhost:8000/`** for the **Reconciliation Console** (or **`http://localhost:8000/docs`** for Swagger/OpenAPI).
2. Click **Run 5,000-Row Demo** to generate a synthetic CRM vs settlement batch with injected mismatches, missing records, and duplicates.
3. Watch live SSE progress, inspect filtered discrepancies, and click **Download CSV Report** to stream the export.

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

See [docs/ARCHITECTURE_TRADEOFFS.md](docs/ARCHITECTURE_TRADEOFFS.md) for detailed engineering trade-offs.
