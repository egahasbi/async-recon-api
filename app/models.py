import enum
import uuid
from datetime import UTC, datetime

from sqlalchemy import DateTime, Enum, Float, ForeignKey, Index, Integer, String, Text
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.database import Base


class JobStatus(enum.StrEnum):
    """Lifecycle states for an async reconciliation job."""

    QUEUED = "QUEUED"
    PROCESSING = "PROCESSING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"


class DiscrepancyType(enum.StrEnum):
    """Classification of non-matched reconciliation records."""

    AMOUNT_MISMATCH = "AMOUNT_MISMATCH"
    MISSING_IN_TARGET = "MISSING_IN_TARGET"
    MISSING_IN_SOURCE = "MISSING_IN_SOURCE"
    DUPLICATE_IN_SOURCE = "DUPLICATE_IN_SOURCE"
    DUPLICATE_IN_TARGET = "DUPLICATE_IN_TARGET"


def _utc_now() -> datetime:
    return datetime.now(UTC)


class ReconciliationJob(Base):
    """Persisted reconciliation job metadata and summary metrics."""

    __tablename__ = "reconciliation_jobs"

    id: Mapped[str] = mapped_column(
        String(36), primary_key=True, default=lambda: str(uuid.uuid4())
    )
    idempotency_key: Mapped[str | None] = mapped_column(
        String(128), unique=True, nullable=True, index=True
    )
    status: Mapped[JobStatus] = mapped_column(
        Enum(JobStatus), default=JobStatus.QUEUED, nullable=False, index=True
    )
    tolerance_cents: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    progress_pct: Mapped[float] = mapped_column(Float, default=0.0, nullable=False)

    total_source: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    total_target: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    matched_count: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    mismatch_count: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    missing_count: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    duplicate_count: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    total_discrepancy_cents: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    duration_ms: Mapped[int | None] = mapped_column(Integer, nullable=True)

    error_message: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=_utc_now, nullable=False
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=_utc_now, onupdate=_utc_now, nullable=False
    )
    completed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )

    discrepancies: Mapped[list["DiscrepancyRecord"]] = relationship(
        back_populates="job", cascade="all, delete-orphan"
    )


class DiscrepancyRecord(Base):
    """Individual discrepancy row produced by a reconciliation job."""

    __tablename__ = "discrepancy_records"
    __table_args__ = (Index("ix_discrepancy_job_type", "job_id", "discrepancy_type"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    job_id: Mapped[str] = mapped_column(
        String(36),
        ForeignKey("reconciliation_jobs.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    reference_id: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    discrepancy_type: Mapped[DiscrepancyType] = mapped_column(
        Enum(DiscrepancyType), nullable=False
    )
    source_amount_cents: Mapped[int | None] = mapped_column(Integer, nullable=True)
    target_amount_cents: Mapped[int | None] = mapped_column(Integer, nullable=True)
    delta_cents: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    currency: Mapped[str] = mapped_column(String(8), default="USD", nullable=False)
    details: Mapped[str | None] = mapped_column(String(255), nullable=True)

    job: Mapped[ReconciliationJob] = relationship(back_populates="discrepancies")
