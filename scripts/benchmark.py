import asyncio
import statistics
import tempfile
import time
from pathlib import Path

from httpx import ASGITransport, AsyncClient

from app.api.routes import get_db
from app.database import Base, create_engine_and_sessionmaker
from app.main import app
from app.schemas import TransactionRecord
from app.services.demo_generator import generate_synthetic_batch
from app.services.reconciler import reconcile_batches
from app.services.worker import ReconciliationWorker


def _sync_naive_reconcile(
    source_records: list[TransactionRecord],
    target_records: list[TransactionRecord],
    tolerance_cents: int = 0,
) -> tuple[int, int]:
    """Naive synchronous O(N*M) / blocking baseline for comparison."""
    target_map = {r.reference_id: r for r in target_records}
    matched = 0
    mismatched = 0
    for src in source_records:
        tgt = target_map.get(src.reference_id)
        if tgt is not None:
            if abs(src.amount_cents - tgt.amount_cents) <= tolerance_cents:
                matched += 1
            else:
                mismatched += 1
    return matched, mismatched


def _percentile(sorted_values: list[float], pct: float) -> float:
    if not sorted_values:
        return 0.0
    idx = min(len(sorted_values) - 1, int(round((pct / 100.0) * (len(sorted_values) - 1))))
    return sorted_values[idx]


async def run_benchmark() -> None:
    record_count = 10_000
    source_records, target_records = generate_synthetic_batch(record_count=record_count, seed=42)

    # 1. Sync naive baseline
    t0 = time.perf_counter()
    _sync_naive_reconcile(source_records, target_records, tolerance_cents=5)
    sync_ms = (time.perf_counter() - t0) * 1000.0
    sync_rps = record_count / (sync_ms / 1000.0)

    # 2. Chunked async pipeline
    t1 = time.perf_counter()
    await reconcile_batches(
        source_records, target_records, tolerance_cents=5, chunk_size=500
    )
    async_ms = (time.perf_counter() - t1) * 1000.0
    async_rps = record_count / (async_ms / 1000.0)

    # 3. Event-loop responsiveness (GET /health p50/p95) during heavy background job
    with tempfile.TemporaryDirectory() as tmpdir:
        db_path = Path(tmpdir) / "bench.db"
        engine, session_factory = create_engine_and_sessionmaker(
            f"sqlite+aiosqlite:///{db_path}"
        )
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)

        worker = ReconciliationWorker(
            session_factory=session_factory, concurrency=2, chunk_size=500
        )
        app.state.worker = worker
        await worker.start()

        async def override_get_db():  # type: ignore[no-untyped-def]
            async with session_factory() as session:
                yield session

        app.dependency_overrides[get_db] = override_get_db

        latencies_ms: list[float] = []
        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://benchmark"
        ) as client:
            resp = await client.post(
                "/api/v1/demo/generate",
                json={"record_count": 20_000, "tolerance_cents": 5},
            )
            assert resp.status_code == 202
            job_id = resp.json()["job_id"]

            while True:
                h_start = time.perf_counter()
                h_resp = await client.get("/health")
                h_ms = (time.perf_counter() - h_start) * 1000.0
                assert h_resp.status_code == 200
                latencies_ms.append(h_ms)

                status_resp = await client.get(f"/api/v1/reconciliations/{job_id}")
                if status_resp.json()["status"] in ("COMPLETED", "FAILED"):
                    break
                await asyncio.sleep(0.01)

        app.dependency_overrides.clear()
        await worker.stop()
        await engine.dispose()

    latencies_ms.sort()
    p50 = statistics.median(latencies_ms)
    p95 = _percentile(latencies_ms, 95.0)

    print("=== Async Reconciliation Engine Benchmark ===")
    print(f"Dataset size: {record_count:,} source records")
    print(f"Sync naive baseline : {sync_ms:8.2f} ms ({sync_rps:,.0f} rows/sec)")
    print(f"Chunked async engine: {async_ms:8.2f} ms ({async_rps:,.0f} rows/sec)")
    print(
        f"Event-loop GET /health during 20,000-row background job "
        f"({len(latencies_ms)} probes): p50={p50:.2f} ms, p95={p95:.2f} ms"
    )


if __name__ == "__main__":
    asyncio.run(run_benchmark())
