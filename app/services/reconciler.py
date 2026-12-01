import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field

from app.models import DiscrepancyType
from app.schemas import TransactionRecord


@dataclass(slots=True)
class DiscrepancyItemData:
    """In-memory representation of a detected discrepancy."""

    reference_id: str
    discrepancy_type: DiscrepancyType
    source_amount_cents: int | None
    target_amount_cents: int | None
    delta_cents: int
    currency: str
    details: str | None = None


@dataclass(slots=True)
class ReconciliationResult:
    """Aggregated outcome of a reconciliation run."""

    total_source: int
    total_target: int
    matched_count: int = 0
    mismatch_count: int = 0
    missing_count: int = 0
    duplicate_count: int = 0
    total_discrepancy_cents: int = 0
    discrepancies: list[DiscrepancyItemData] = field(default_factory=list)


def _index_records(
    records: list[TransactionRecord],
    duplicate_type: DiscrepancyType,
    is_source: bool,
) -> tuple[dict[str, TransactionRecord], list[DiscrepancyItemData]]:
    """Index records by reference_id, emitting duplicate discrepancies for extra occurrences."""
    index: dict[str, TransactionRecord] = {}
    duplicates: list[DiscrepancyItemData] = []

    for rec in records:
        if rec.reference_id in index:
            duplicates.append(
                DiscrepancyItemData(
                    reference_id=rec.reference_id,
                    discrepancy_type=duplicate_type,
                    source_amount_cents=rec.amount_cents if is_source else None,
                    target_amount_cents=None if is_source else rec.amount_cents,
                    delta_cents=rec.amount_cents if is_source else -rec.amount_cents,
                    currency=rec.currency,
                    details=f"Duplicate reference_id in {'source' if is_source else 'target'}",
                )
            )
        else:
            index[rec.reference_id] = rec

    return index, duplicates


async def reconcile_batches(
    source_records: list[TransactionRecord],
    target_records: list[TransactionRecord],
    tolerance_cents: int = 0,
    chunk_size: int = 500,
    on_progress: Callable[[float], Awaitable[None]] | None = None,
) -> ReconciliationResult:
    """Deterministically reconcile source and target records with cooperative async yielding."""
    result = ReconciliationResult(
        total_source=len(source_records),
        total_target=len(target_records),
    )

    source_index, source_dups = _index_records(
        source_records, DiscrepancyType.DUPLICATE_IN_SOURCE, is_source=True
    )
    target_index, target_dups = _index_records(
        target_records, DiscrepancyType.DUPLICATE_IN_TARGET, is_source=False
    )

    result.duplicate_count = len(source_dups) + len(target_dups)
    result.discrepancies.extend(source_dups)
    result.discrepancies.extend(target_dups)

    all_keys = list(source_index.keys() | target_index.keys())
    total_keys = len(all_keys)
    if total_keys == 0:
        if on_progress is not None:
            await on_progress(100.0)
        return result

    effective_chunk = max(1, chunk_size)
    for start in range(0, total_keys, effective_chunk):
        chunk_keys = all_keys[start : start + effective_chunk]
        for ref_id in chunk_keys:
            src = source_index.get(ref_id)
            tgt = target_index.get(ref_id)

            if src is not None and tgt is not None:
                delta = src.amount_cents - tgt.amount_cents
                if abs(delta) <= tolerance_cents:
                    result.matched_count += 1
                else:
                    result.mismatch_count += 1
                    result.total_discrepancy_cents += abs(delta)
                    result.discrepancies.append(
                        DiscrepancyItemData(
                            reference_id=ref_id,
                            discrepancy_type=DiscrepancyType.AMOUNT_MISMATCH,
                            source_amount_cents=src.amount_cents,
                            target_amount_cents=tgt.amount_cents,
                            delta_cents=delta,
                            currency=src.currency,
                            details=f"Amount delta {delta} cents (tolerance {tolerance_cents})",
                        )
                    )
            elif src is not None:
                result.missing_count += 1
                result.total_discrepancy_cents += abs(src.amount_cents)
                result.discrepancies.append(
                    DiscrepancyItemData(
                        reference_id=ref_id,
                        discrepancy_type=DiscrepancyType.MISSING_IN_TARGET,
                        source_amount_cents=src.amount_cents,
                        target_amount_cents=None,
                        delta_cents=src.amount_cents,
                        currency=src.currency,
                        details="Present in source, missing in target",
                    )
                )
            elif tgt is not None:
                result.missing_count += 1
                result.total_discrepancy_cents += abs(tgt.amount_cents)
                result.discrepancies.append(
                    DiscrepancyItemData(
                        reference_id=ref_id,
                        discrepancy_type=DiscrepancyType.MISSING_IN_SOURCE,
                        source_amount_cents=None,
                        target_amount_cents=tgt.amount_cents,
                        delta_cents=-tgt.amount_cents,
                        currency=tgt.currency,
                        details="Present in target, missing in source",
                    )
                )

        processed = min(start + effective_chunk, total_keys)
        if on_progress is not None:
            await on_progress(round((processed / total_keys) * 100.0, 2))

        # Cooperative yield so the event loop remains responsive to health checks & API calls.
        await asyncio.sleep(0)

    return result
