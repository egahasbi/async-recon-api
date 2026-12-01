import asyncio
import contextlib
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.config import settings
from app.models import DiscrepancyRecord, JobStatus, ReconciliationJob
from app.schemas import TransactionRecord
from app.services.reconciler import reconcile_batches


@dataclass(slots=True)
class QueuedJob:
    """In-memory payload for a queued reconciliation job."""

    job_id: str
    source_records: list[TransactionRecord]
    target_records: list[TransactionRecord]
    tolerance_cents: int


class ReconciliationWorker:
    """Async background worker pool with bounded concurrency and SSE event broadcasting."""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        concurrency: int = settings.worker_concurrency,
        chunk_size: int = settings.chunk_size,
    ) -> None:
        self._session_factory = session_factory
        self._semaphore = asyncio.Semaphore(max(1, concurrency))
        self._chunk_size = chunk_size
        self._queue: asyncio.Queue[QueuedJob] = asyncio.Queue()
        self._tasks: set[asyncio.Task[None]] = set()
        self._dispatcher_task: asyncio.Task[None] | None = None
        self._running = False
        self._subscribers: dict[str, list[asyncio.Queue[dict[str, Any]]]] = {}

    @property
    def queue_depth(self) -> int:
        """Current number of jobs waiting in the queue."""
        return self._queue.qsize()

    async def start(self) -> None:
        """Start the background dispatcher loop."""
        if self._running:
            return
        self._running = True
        self._dispatcher_task = asyncio.create_task(self._dispatch_loop())

    async def stop(self) -> None:
        """Gracefully stop the dispatcher and wait for active tasks."""
        self._running = False
        if self._dispatcher_task is not None:
            self._dispatcher_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._dispatcher_task
            self._dispatcher_task = None

        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)

    async def enqueue(self, job: QueuedJob) -> None:
        """Enqueue a reconciliation job for background execution."""
        await self._queue.put(job)

    def subscribe(self, job_id: str) -> asyncio.Queue[dict[str, Any]]:
        """Register an SSE subscriber queue for a job."""
        q: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
        self._subscribers.setdefault(job_id, []).append(q)
        return q

    def unsubscribe(self, job_id: str, q: asyncio.Queue[dict[str, Any]]) -> None:
        """Remove an SSE subscriber queue."""
        queues = self._subscribers.get(job_id)
        if not queues:
            return
        if q in queues:
            queues.remove(q)
        if not queues:
            self._subscribers.pop(job_id, None)

    def _publish(self, job_id: str, event: dict[str, Any]) -> None:
        for q in self._subscribers.get(job_id, []):
            q.put_nowait(event)

    async def _dispatch_loop(self) -> None:
        while self._running:
            job = await self._queue.get()
            task = asyncio.create_task(self._run_with_semaphore(job))
            self._tasks.add(task)
            task.add_done_callback(self._tasks.discard)

    async def _run_with_semaphore(self, job: QueuedJob) -> None:
        async with self._semaphore:
            await self._process_job(job)
            self._queue.task_done()

    async def _process_job(self, job: QueuedJob) -> None:
        started_at = time.perf_counter()
        try:
            async with self._session_factory() as session:
                await session.execute(
                    update(ReconciliationJob)
                    .where(ReconciliationJob.id == job.job_id)
                    .values(status=JobStatus.PROCESSING, progress_pct=0.0)
                )
                await session.commit()

            self._publish(
                job.job_id,
                {"job_id": job.job_id, "status": JobStatus.PROCESSING.value, "progress_pct": 0.0},
            )

            last_reported = 0.0

            async def on_progress(pct: float) -> None:
                nonlocal last_reported
                if pct - last_reported >= 5.0 or pct >= 100.0:
                    last_reported = pct
                    async with self._session_factory() as session:
                        await session.execute(
                            update(ReconciliationJob)
                            .where(ReconciliationJob.id == job.job_id)
                            .values(progress_pct=pct)
                        )
                        await session.commit()
                    self._publish(
                        job.job_id,
                        {
                            "job_id": job.job_id,
                            "status": JobStatus.PROCESSING.value,
                            "progress_pct": pct,
                        },
                    )

            result = await reconcile_batches(
                source_records=job.source_records,
                target_records=job.target_records,
                tolerance_cents=job.tolerance_cents,
                chunk_size=self._chunk_size,
                on_progress=on_progress,
            )

            duration_ms = int((time.perf_counter() - started_at) * 1000)

            async with self._session_factory() as session:
                # Persist discrepancies in chunks to keep memory & transaction size bounded.
                batch_size = 500
                for i in range(0, len(result.discrepancies), batch_size):
                    chunk = result.discrepancies[i : i + batch_size]
                    session.add_all(
                        [
                            DiscrepancyRecord(
                                job_id=job.job_id,
                                reference_id=item.reference_id,
                                discrepancy_type=item.discrepancy_type,
                                source_amount_cents=item.source_amount_cents,
                                target_amount_cents=item.target_amount_cents,
                                delta_cents=item.delta_cents,
                                currency=item.currency,
                                details=item.details,
                            )
                            for item in chunk
                        ]
                    )

                await session.execute(
                    update(ReconciliationJob)
                    .where(ReconciliationJob.id == job.job_id)
                    .values(
                        status=JobStatus.COMPLETED,
                        progress_pct=100.0,
                        total_source=result.total_source,
                        total_target=result.total_target,
                        matched_count=result.matched_count,
                        mismatch_count=result.mismatch_count,
                        missing_count=result.missing_count,
                        duplicate_count=result.duplicate_count,
                        total_discrepancy_cents=result.total_discrepancy_cents,
                        duration_ms=duration_ms,
                        completed_at=datetime.now(UTC),
                    )
                )
                await session.commit()

            self._publish(
                job.job_id,
                {
                    "job_id": job.job_id,
                    "status": JobStatus.COMPLETED.value,
                    "progress_pct": 100.0,
                    "duration_ms": duration_ms,
                },
            )
        except Exception as exc:
            async with self._session_factory() as session:
                await session.execute(
                    update(ReconciliationJob)
                    .where(ReconciliationJob.id == job.job_id)
                    .values(
                        status=JobStatus.FAILED,
                        error_message=str(exc)[:1000],
                        completed_at=datetime.now(UTC),
                    )
                )
                await session.commit()
            self._publish(
                job.job_id,
                {
                    "job_id": job.job_id,
                    "status": JobStatus.FAILED.value,
                    "error_message": str(exc),
                },
            )
