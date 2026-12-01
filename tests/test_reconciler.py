from app.models import DiscrepancyType
from app.schemas import TransactionRecord
from app.services.reconciler import reconcile_batches


async def test_reconcile_all_classifications() -> None:
    source = [
        TransactionRecord(reference_id="TXN-1", amount_cents=1000),
        TransactionRecord(reference_id="TXN-2", amount_cents=2000),
        TransactionRecord(reference_id="TXN-3", amount_cents=3000),
        TransactionRecord(reference_id="TXN-4", amount_cents=4000),
        TransactionRecord(reference_id="TXN-4", amount_cents=4000),  # duplicate in source
    ]
    target = [
        TransactionRecord(reference_id="TXN-1", amount_cents=1003),  # within tolerance=5
        TransactionRecord(reference_id="TXN-2", amount_cents=2100),  # mismatch (-100)
        TransactionRecord(reference_id="TXN-4", amount_cents=4000),
        TransactionRecord(reference_id="TXN-5", amount_cents=5000),  # missing in source
        TransactionRecord(reference_id="TXN-5", amount_cents=5000),  # duplicate in target
    ]

    result = await reconcile_batches(source, target, tolerance_cents=5, chunk_size=2)

    assert result.total_source == 5
    assert result.total_target == 5
    assert result.matched_count == 2  # TXN-1, TXN-4
    assert result.mismatch_count == 1  # TXN-2
    assert result.missing_count == 2  # TXN-3 (in target), TXN-5 (in source)
    assert result.duplicate_count == 2  # TXN-4 (src), TXN-5 (tgt)
    assert result.total_discrepancy_cents == 100 + 3000 + 5000

    by_type = {d.discrepancy_type for d in result.discrepancies}
    assert by_type == {
        DiscrepancyType.AMOUNT_MISMATCH,
        DiscrepancyType.MISSING_IN_TARGET,
        DiscrepancyType.MISSING_IN_SOURCE,
        DiscrepancyType.DUPLICATE_IN_SOURCE,
        DiscrepancyType.DUPLICATE_IN_TARGET,
    }


async def test_reconcile_tolerance_boundary() -> None:
    source = [TransactionRecord(reference_id="TXN-10", amount_cents=1000)]
    target = [TransactionRecord(reference_id="TXN-10", amount_cents=1005)]

    matched = await reconcile_batches(source, target, tolerance_cents=5)
    assert matched.matched_count == 1
    assert matched.mismatch_count == 0

    mismatched = await reconcile_batches(source, target, tolerance_cents=4)
    assert mismatched.matched_count == 0
    assert mismatched.mismatch_count == 1
    assert mismatched.discrepancies[0].delta_cents == -5
