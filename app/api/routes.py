import asyncio
import csv
import io
import json
from collections.abc import AsyncGenerator
from typing import Annotated

from fastapi import (
    APIRouter,
    Depends,
    File,
    Form,
    HTTPException,
    Query,
    Request,
    UploadFile,
    status,
)
from fastapi.responses import StreamingResponse
from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.database import get_db
from app.models import DiscrepancyRecord, DiscrepancyType, JobStatus, ReconciliationJob
from app.schemas import (
    DemoGenerateRequest,
    DiscrepancyItem,
    DiscrepancyListResponse,
    HealthResponse,
    ReconciliationAcceptedResponse,
    ReconciliationCreateRequest,
    ReconciliationJobResponse,
    ReconciliationSummary,
    TransactionRecord,
)
from app.services.demo_generator import generate_synthetic_batch
from app.services.worker import QueuedJob, ReconciliationWorker

router = APIRouter()


def get_worker(request: Request) -> ReconciliationWorker:
    """Retrieve the shared ReconciliationWorker from FastAPI app state."""
    worker: ReconciliationWorker = request.app.state.worker
    return worker


def _parse_csv_records(raw_bytes: bytes, label: str) -> list[TransactionRecord]:
    """Parse CSV bytes with columns reference_id, amount_cents, optional currency."""
    try:
        text = raw_bytes.decode("utf-8-sig")
    except UnicodeDecodeError as exc:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"{label} must be valid UTF-8 CSV",
        ) from exc

    reader = csv.DictReader(io.StringIO(text))
    if not reader.fieldnames or not {"reference_id", "amount_cents"}.issubset(
        set(reader.fieldnames)
    ):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"{label} CSV must contain 'reference_id' and 'amount_cents' headers",
        )

    records: list[TransactionRecord] = []
    for idx, row in enumerate(reader, start=2):
        ref_id = (row.get("reference_id") or "").strip()
        raw_amount = (row.get("amount_cents") or "").strip()
        currency = (row.get("currency") or "USD").strip() or "USD"
        if not ref_id or not raw_amount:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=f"{label} CSV row {idx}: missing reference_id or amount_cents",
            )
        try:
            amount_cents = int(raw_amount)
        except ValueError as exc:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=f"{label} CSV row {idx}: invalid integer amount_cents '{raw_amount}'",
            ) from exc
        records.append(
            TransactionRecord(reference_id=ref_id, amount_cents=amount_cents, currency=currency)
        )

    if not records:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"{label} CSV contains no data rows",
        )
    return records


async def _create_and_enqueue_job(
    db: AsyncSession,
    worker: ReconciliationWorker,
    source_records: list[TransactionRecord],
    target_records: list[TransactionRecord],
    tolerance_cents: int,
    idempotency_key: str | None,
) -> ReconciliationAcceptedResponse:
    """Create a job with atomic DB-level idempotency deduplication and enqueue it."""
    if idempotency_key is not None:
        existing = await db.scalar(
            select(ReconciliationJob).where(
                ReconciliationJob.idempotency_key == idempotency_key
            )
        )
        if existing is not None:
            return ReconciliationAcceptedResponse(
                job_id=existing.id,
                status=existing.status,
                status_url=f"/api/v1/reconciliations/{existing.id}",
                deduplicated=True,
            )

    job = ReconciliationJob(
        idempotency_key=idempotency_key,
        status=JobStatus.QUEUED,
        tolerance_cents=tolerance_cents,
        total_source=len(source_records),
        total_target=len(target_records),
    )
    db.add(job)
    try:
        await db.commit()
        await db.refresh(job)
    except IntegrityError:
        await db.rollback()
        if idempotency_key is not None:
            existing = await db.scalar(
                select(ReconciliationJob).where(
                    ReconciliationJob.idempotency_key == idempotency_key
                )
            )
            if existing is not None:
                return ReconciliationAcceptedResponse(
                    job_id=existing.id,
                    status=existing.status,
                    status_url=f"/api/v1/reconciliations/{existing.id}",
                    deduplicated=True,
                )
        raise

    await worker.enqueue(
        QueuedJob(
            job_id=job.id,
            source_records=source_records,
            target_records=target_records,
            tolerance_cents=tolerance_cents,
        )
    )
    return ReconciliationAcceptedResponse(
        job_id=job.id,
        status=job.status,
        status_url=f"/api/v1/reconciliations/{job.id}",
        deduplicated=False,
    )


@router.get("/health", response_model=HealthResponse, tags=["System"])
async def health_check(
    worker: Annotated[ReconciliationWorker, Depends(get_worker)],
) -> HealthResponse:
    """Lightweight health check endpoint."""
    return HealthResponse(status="ok", queue_depth=worker.queue_depth)


@router.post(
    "/api/v1/reconciliations",
    response_model=ReconciliationAcceptedResponse,
    status_code=status.HTTP_202_ACCEPTED,
    tags=["Reconciliations"],
)
async def create_reconciliation(
    payload: ReconciliationCreateRequest,
    db: Annotated[AsyncSession, Depends(get_db)],
    worker: Annotated[ReconciliationWorker, Depends(get_worker)],
) -> ReconciliationAcceptedResponse:
    """Submit a JSON batch of source and target records for async reconciliation."""
    return await _create_and_enqueue_job(
        db=db,
        worker=worker,
        source_records=payload.source_records,
        target_records=payload.target_records,
        tolerance_cents=payload.tolerance_cents,
        idempotency_key=payload.idempotency_key,
    )


@router.post(
    "/api/v1/reconciliations/upload",
    response_model=ReconciliationAcceptedResponse,
    status_code=status.HTTP_202_ACCEPTED,
    tags=["Reconciliations"],
)
async def upload_reconciliation_csv(
    db: Annotated[AsyncSession, Depends(get_db)],
    worker: Annotated[ReconciliationWorker, Depends(get_worker)],
    source_file: Annotated[UploadFile, File(...)],
    target_file: Annotated[UploadFile, File(...)],
    tolerance_cents: Annotated[int, Form(ge=0)] = 0,
    idempotency_key: Annotated[str | None, Form()] = None,
) -> ReconciliationAcceptedResponse:
    """Upload source and target CSV files for async reconciliation."""
    source_bytes = await source_file.read()
    target_bytes = await target_file.read()
    source_records = _parse_csv_records(source_bytes, "source_file")
    target_records = _parse_csv_records(target_bytes, "target_file")
    cleaned_key = idempotency_key.strip() if idempotency_key and idempotency_key.strip() else None

    return await _create_and_enqueue_job(
        db=db,
        worker=worker,
        source_records=source_records,
        target_records=target_records,
        tolerance_cents=tolerance_cents,
        idempotency_key=cleaned_key,
    )


@router.post(
    "/api/v1/demo/generate",
    response_model=ReconciliationAcceptedResponse,
    status_code=status.HTTP_202_ACCEPTED,
    tags=["Demo"],
)
async def generate_demo_reconciliation(
    payload: DemoGenerateRequest,
    db: Annotated[AsyncSession, Depends(get_db)],
    worker: Annotated[ReconciliationWorker, Depends(get_worker)],
) -> ReconciliationAcceptedResponse:
    """Generate a synthetic CRM vs settlement batch and trigger async reconciliation."""
    source_records, target_records = generate_synthetic_batch(record_count=payload.record_count)
    return await _create_and_enqueue_job(
        db=db,
        worker=worker,
        source_records=source_records,
        target_records=target_records,
        tolerance_cents=payload.tolerance_cents,
        idempotency_key=None,
    )


@router.get(
    "/api/v1/reconciliations/{job_id}",
    response_model=ReconciliationJobResponse,
    tags=["Reconciliations"],
)
async def get_reconciliation_job(
    job_id: str,
    db: Annotated[AsyncSession, Depends(get_db)],
) -> ReconciliationJobResponse:
    """Fetch current job status, progress percentage, and summary metrics."""
    job = await db.get(ReconciliationJob, job_id)
    if job is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Job not found")

    return ReconciliationJobResponse(
        job_id=job.id,
        idempotency_key=job.idempotency_key,
        status=job.status,
        tolerance_cents=job.tolerance_cents,
        progress_pct=job.progress_pct,
        summary=ReconciliationSummary(
            total_source=job.total_source,
            total_target=job.total_target,
            matched_count=job.matched_count,
            mismatch_count=job.mismatch_count,
            missing_count=job.missing_count,
            duplicate_count=job.duplicate_count,
            total_discrepancy_cents=job.total_discrepancy_cents,
            duration_ms=job.duration_ms,
        ),
        error_message=job.error_message,
        created_at=job.created_at,
        updated_at=job.updated_at,
        completed_at=job.completed_at,
    )


@router.get("/api/v1/reconciliations/{job_id}/stream", tags=["Reconciliations"])
async def stream_reconciliation_progress(
    job_id: str,
    db: Annotated[AsyncSession, Depends(get_db)],
    worker: Annotated[ReconciliationWorker, Depends(get_worker)],
) -> StreamingResponse:
    """Server-Sent Events (SSE) stream for real-time reconciliation job progress."""
    job = await db.get(ReconciliationJob, job_id)
    if job is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Job not found")

    async def event_generator() -> AsyncGenerator[str, None]:
        initial = {
            "job_id": job.id,
            "status": job.status.value,
            "progress_pct": job.progress_pct,
        }
        yield f"data: {json.dumps(initial)}\n\n"

        if job.status in (JobStatus.COMPLETED, JobStatus.FAILED):
            return

        q = worker.subscribe(job_id)
        try:
            while True:
                try:
                    event = await asyncio.wait_for(q.get(), timeout=15.0)
                    yield f"data: {json.dumps(event)}\n\n"
                    if event.get("status") in (JobStatus.COMPLETED.value, JobStatus.FAILED.value):
                        break
                except TimeoutError:
                    yield ": keep-alive\n\n"
        finally:
            worker.unsubscribe(job_id, q)

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@router.get(
    "/api/v1/reconciliations/{job_id}/discrepancies",
    response_model=DiscrepancyListResponse,
    tags=["Reconciliations"],
)
async def list_discrepancies(
    job_id: str,
    db: Annotated[AsyncSession, Depends(get_db)],
    discrepancy_type: Annotated[DiscrepancyType | None, Query()] = None,
    limit: Annotated[int, Query(ge=1, le=500)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> DiscrepancyListResponse:
    """List paginated discrepancies for a job, optionally filtered by type."""
    job = await db.get(ReconciliationJob, job_id)
    if job is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Job not found")

    base_filter = [DiscrepancyRecord.job_id == job_id]
    if discrepancy_type is not None:
        base_filter.append(DiscrepancyRecord.discrepancy_type == discrepancy_type)

    total = (
        await db.scalar(select(func.count(DiscrepancyRecord.id)).where(*base_filter))
    ) or 0

    rows = (
        await db.scalars(
            select(DiscrepancyRecord)
            .where(*base_filter)
            .order_by(DiscrepancyRecord.id.asc())
            .limit(limit)
            .offset(offset)
        )
    ).all()

    return DiscrepancyListResponse(
        job_id=job_id,
        total=total,
        limit=limit,
        offset=offset,
        items=[DiscrepancyItem.model_validate(r) for r in rows],
    )


@router.get("/api/v1/reconciliations/{job_id}/export.csv", tags=["Reconciliations"])
async def export_discrepancies_csv(
    job_id: str,
    db: Annotated[AsyncSession, Depends(get_db)],
    discrepancy_type: Annotated[DiscrepancyType | None, Query()] = None,
) -> StreamingResponse:
    """Stream discrepancies as a downloadable CSV report without buffering in RAM."""
    job = await db.get(ReconciliationJob, job_id)
    if job is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Job not found")

    async def csv_stream() -> AsyncGenerator[str, None]:
        buffer = io.StringIO()
        writer = csv.writer(buffer)
        writer.writerow(
            [
                "id",
                "reference_id",
                "discrepancy_type",
                "source_amount_cents",
                "target_amount_cents",
                "delta_cents",
                "currency",
                "details",
            ]
        )
        yield buffer.getvalue()
        buffer.seek(0)
        buffer.truncate(0)

        filters = [DiscrepancyRecord.job_id == job_id]
        if discrepancy_type is not None:
            filters.append(DiscrepancyRecord.discrepancy_type == discrepancy_type)

        stmt = (
            select(DiscrepancyRecord)
            .where(*filters)
            .order_by(DiscrepancyRecord.id.asc())
            .execution_options(yield_per=500)
        )
        result = await db.stream_scalars(stmt)
        async for row in result:
            writer.writerow(
                [
                    row.id,
                    row.reference_id,
                    row.discrepancy_type.value,
                    row.source_amount_cents if row.source_amount_cents is not None else "",
                    row.target_amount_cents if row.target_amount_cents is not None else "",
                    row.delta_cents,
                    row.currency,
                    row.details or "",
                ]
            )
            yield buffer.getvalue()
            buffer.seek(0)
            buffer.truncate(0)

    return StreamingResponse(
        csv_stream(),
        media_type="text/csv",
        headers={"Content-Disposition": f'attachment; filename="reconciliation_{job_id}.csv"'},
    )
