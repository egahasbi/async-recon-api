from datetime import datetime

from pydantic import BaseModel, ConfigDict, Field

from app.models import DiscrepancyType, JobStatus


class TransactionRecord(BaseModel):
    """Single financial record from either source (CRM/ledger) or target (settlement)."""

    reference_id: str = Field(..., min_length=1, max_length=128)
    amount_cents: int
    currency: str = Field(default="USD", min_length=3, max_length=8)


class ReconciliationCreateRequest(BaseModel):
    """JSON payload to submit an async reconciliation batch."""

    source_records: list[TransactionRecord] = Field(..., min_length=1)
    target_records: list[TransactionRecord] = Field(..., min_length=1)
    tolerance_cents: int = Field(default=0, ge=0)
    idempotency_key: str | None = Field(default=None, min_length=1, max_length=128)


class ReconciliationAcceptedResponse(BaseModel):
    """Immediate 202 Accepted response when a job is queued or deduplicated."""

    job_id: str
    status: JobStatus
    status_url: str
    deduplicated: bool = False


class ReconciliationSummary(BaseModel):
    """Summary metrics for a reconciliation job."""

    total_source: int
    total_target: int
    matched_count: int
    mismatch_count: int
    missing_count: int
    duplicate_count: int
    total_discrepancy_cents: int
    duration_ms: int | None = None


class ReconciliationJobResponse(BaseModel):
    """Full job status and summary response."""

    model_config = ConfigDict(from_attributes=True)

    job_id: str
    idempotency_key: str | None = None
    status: JobStatus
    tolerance_cents: int
    progress_pct: float
    summary: ReconciliationSummary
    error_message: str | None = None
    created_at: datetime
    updated_at: datetime
    completed_at: datetime | None = None


class DiscrepancyItem(BaseModel):
    """Single discrepancy item returned by the paginated discrepancies endpoint."""

    model_config = ConfigDict(from_attributes=True)

    id: int
    reference_id: str
    discrepancy_type: DiscrepancyType
    source_amount_cents: int | None
    target_amount_cents: int | None
    delta_cents: int
    currency: str
    details: str | None = None


class DiscrepancyListResponse(BaseModel):
    """Paginated list of discrepancies for a job."""

    job_id: str
    total: int
    limit: int
    offset: int
    items: list[DiscrepancyItem]


class DemoGenerateRequest(BaseModel):
    """Parameters for generating a synthetic reconciliation batch."""

    record_count: int = Field(default=5000, ge=100, le=50000)
    tolerance_cents: int = Field(default=5, ge=0)


class HealthResponse(BaseModel):
    """Health check response."""

    status: str
    queue_depth: int
