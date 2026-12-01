import asyncio
from collections.abc import AsyncGenerator
from pathlib import Path

import pytest
from httpx import ASGITransport, AsyncClient

from app.database import Base, create_engine_and_sessionmaker, get_db
from app.main import app
from app.services.worker import ReconciliationWorker


@pytest.fixture
async def client(tmp_path: Path) -> AsyncGenerator[AsyncClient, None]:
    db_path = tmp_path / "test_recon.db"
    engine, session_factory = create_engine_and_sessionmaker(f"sqlite+aiosqlite:///{db_path}")

    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    worker = ReconciliationWorker(session_factory=session_factory, concurrency=2, chunk_size=100)
    app.state.worker = worker
    await worker.start()

    async def override_get_db() -> AsyncGenerator[object, None]:
        async with session_factory() as session:
            yield session

    app.dependency_overrides[get_db] = override_get_db

    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://testserver"
    ) as ac:
        yield ac

    app.dependency_overrides.clear()
    await worker.stop()
    await engine.dispose()


async def _wait_for_completion(client: AsyncClient, job_id: str) -> dict[str, object]:
    for _ in range(50):
        resp = await client.get(f"/api/v1/reconciliations/{job_id}")
        assert resp.status_code == 200
        data: dict[str, object] = resp.json()
        if data["status"] in ("COMPLETED", "FAILED"):
            return data
        await asyncio.sleep(0.05)
    raise AssertionError(f"Job {job_id} did not complete in time")


async def test_health_and_console(client: AsyncClient) -> None:
    health = await client.get("/health")
    assert health.status_code == 200
    assert health.json()["status"] == "ok"

    console = await client.get("/")
    assert console.status_code == 200
    assert "Async Reconciliation Engine" in console.text


async def test_create_job_and_idempotency(client: AsyncClient) -> None:
    payload = {
        "idempotency_key": "batch-2026-12-01-a",
        "tolerance_cents": 0,
        "source_records": [
            {"reference_id": "R-1", "amount_cents": 1000, "currency": "USD"},
            {"reference_id": "R-2", "amount_cents": 2000, "currency": "USD"},
        ],
        "target_records": [
            {"reference_id": "R-1", "amount_cents": 1000, "currency": "USD"},
            {"reference_id": "R-2", "amount_cents": 2500, "currency": "USD"},
        ],
    }

    first = await client.post("/api/v1/reconciliations", json=payload)
    assert first.status_code == 202
    first_data = first.json()
    assert first_data["deduplicated"] is False

    second = await client.post("/api/v1/reconciliations", json=payload)
    assert second.status_code == 202
    second_data = second.json()
    assert second_data["deduplicated"] is True
    assert second_data["job_id"] == first_data["job_id"]

    job = await _wait_for_completion(client, first_data["job_id"])
    assert job["status"] == "COMPLETED"
    summary = job["summary"]
    assert isinstance(summary, dict)
    assert summary["matched_count"] == 1
    assert summary["mismatch_count"] == 1

    discrepancies = await client.get(
        f"/api/v1/reconciliations/{first_data['job_id']}/discrepancies",
        params={"discrepancy_type": "AMOUNT_MISMATCH"},
    )
    assert discrepancies.status_code == 200
    disc_data = discrepancies.json()
    assert disc_data["total"] == 1
    assert disc_data["items"][0]["reference_id"] == "R-2"

    csv_resp = await client.get(
        f"/api/v1/reconciliations/{first_data['job_id']}/export.csv"
    )
    assert csv_resp.status_code == 200
    assert "text/csv" in csv_resp.headers["content-type"]
    assert "R-2,AMOUNT_MISMATCH,2000,2500,-500,USD" in csv_resp.text


async def test_csv_upload_and_demo_generate(client: AsyncClient) -> None:
    source_csv = b"reference_id,amount_cents,currency\nINV-1,5000,USD\nINV-2,7500,USD\n"
    target_csv = b"reference_id,amount_cents,currency\nINV-1,5000,USD\n"

    upload_resp = await client.post(
        "/api/v1/reconciliations/upload",
        files={
            "source_file": ("source.csv", source_csv, "text/csv"),
            "target_file": ("target.csv", target_csv, "text/csv"),
        },
        data={"tolerance_cents": "0", "idempotency_key": "csv-upload-1"},
    )
    assert upload_resp.status_code == 202
    job_id = upload_resp.json()["job_id"]
    job = await _wait_for_completion(client, job_id)
    assert job["status"] == "COMPLETED"
    assert job["summary"]["matched_count"] == 1  # type: ignore[index]
    assert job["summary"]["missing_count"] == 1  # type: ignore[index]

    demo_resp = await client.post(
        "/api/v1/demo/generate", json={"record_count": 200, "tolerance_cents": 5}
    )
    assert demo_resp.status_code == 202
    demo_job = await _wait_for_completion(client, demo_resp.json()["job_id"])
    assert demo_job["status"] == "COMPLETED"
