"""Initial schema for reconciliation_jobs and discrepancy_records.

Revision ID: 0001
Revises:
Create Date: 2026-12-01
"""
from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op

revision: str = "0001"
down_revision: str | Sequence[str] | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "reconciliation_jobs",
        sa.Column("id", sa.String(length=36), nullable=False),
        sa.Column("idempotency_key", sa.String(length=128), nullable=True),
        sa.Column(
            "status",
            sa.Enum("QUEUED", "PROCESSING", "COMPLETED", "FAILED", name="jobstatus"),
            nullable=False,
        ),
        sa.Column("tolerance_cents", sa.Integer(), nullable=False),
        sa.Column("progress_pct", sa.Float(), nullable=False),
        sa.Column("total_source", sa.Integer(), nullable=False),
        sa.Column("total_target", sa.Integer(), nullable=False),
        sa.Column("matched_count", sa.Integer(), nullable=False),
        sa.Column("mismatch_count", sa.Integer(), nullable=False),
        sa.Column("missing_count", sa.Integer(), nullable=False),
        sa.Column("duplicate_count", sa.Integer(), nullable=False),
        sa.Column("total_discrepancy_cents", sa.Integer(), nullable=False),
        sa.Column("duration_ms", sa.Integer(), nullable=True),
        sa.Column("error_message", sa.Text(), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("completed_at", sa.DateTime(timezone=True), nullable=True),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        "ix_reconciliation_jobs_idempotency_key",
        "reconciliation_jobs",
        ["idempotency_key"],
        unique=True,
    )
    op.create_index("ix_reconciliation_jobs_status", "reconciliation_jobs", ["status"])

    op.create_table(
        "discrepancy_records",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
        sa.Column("job_id", sa.String(length=36), nullable=False),
        sa.Column("reference_id", sa.String(length=128), nullable=False),
        sa.Column(
            "discrepancy_type",
            sa.Enum(
                "AMOUNT_MISMATCH",
                "MISSING_IN_TARGET",
                "MISSING_IN_SOURCE",
                "DUPLICATE_IN_SOURCE",
                "DUPLICATE_IN_TARGET",
                name="discrepancytype",
            ),
            nullable=False,
        ),
        sa.Column("source_amount_cents", sa.Integer(), nullable=True),
        sa.Column("target_amount_cents", sa.Integer(), nullable=True),
        sa.Column("delta_cents", sa.Integer(), nullable=False),
        sa.Column("currency", sa.String(length=8), nullable=False),
        sa.Column("details", sa.String(length=255), nullable=True),
        sa.ForeignKeyConstraint(["job_id"], ["reconciliation_jobs.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index("ix_discrepancy_records_job_id", "discrepancy_records", ["job_id"])
    op.create_index(
        "ix_discrepancy_records_reference_id", "discrepancy_records", ["reference_id"]
    )
    op.create_index(
        "ix_discrepancy_job_type",
        "discrepancy_records",
        ["job_id", "discrepancy_type"],
    )


def downgrade() -> None:
    op.drop_index("ix_discrepancy_job_type", table_name="discrepancy_records")
    op.drop_index("ix_discrepancy_records_reference_id", table_name="discrepancy_records")
    op.drop_index("ix_discrepancy_records_job_id", table_name="discrepancy_records")
    op.drop_table("discrepancy_records")
    op.drop_index("ix_reconciliation_jobs_status", table_name="reconciliation_jobs")
    op.drop_index("ix_reconciliation_jobs_idempotency_key", table_name="reconciliation_jobs")
    op.drop_table("reconciliation_jobs")
