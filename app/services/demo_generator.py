import random

from app.schemas import TransactionRecord


def generate_synthetic_batch(
    record_count: int = 5000,
    seed: int = 42,
) -> tuple[list[TransactionRecord], list[TransactionRecord]]:
    """Generate a realistic CRM vs payment settlement batch with injected anomalies."""
    rng = random.Random(seed)
    source_records: list[TransactionRecord] = []
    target_records: list[TransactionRecord] = []

    for i in range(1, record_count + 1):
        ref_id = f"TXN-{i:06d}"
        amount_cents = rng.randint(500, 250000)
        currency = "USD"
        roll = rng.random()

        if roll < 0.88:
            # Exact match or within tiny rounding
            source_records.append(
                TransactionRecord(reference_id=ref_id, amount_cents=amount_cents, currency=currency)
            )
            target_records.append(
                TransactionRecord(reference_id=ref_id, amount_cents=amount_cents, currency=currency)
            )
        elif roll < 0.93:
            # Amount mismatch (e.g. fee deduction or FX slippage)
            delta = rng.choice([-1500, -500, 250, 1200, 4999])
            source_records.append(
                TransactionRecord(reference_id=ref_id, amount_cents=amount_cents, currency=currency)
            )
            target_records.append(
                TransactionRecord(
                    reference_id=ref_id,
                    amount_cents=max(1, amount_cents + delta),
                    currency=currency,
                )
            )
        elif roll < 0.96:
            # Missing in target (unsettled CRM order)
            source_records.append(
                TransactionRecord(reference_id=ref_id, amount_cents=amount_cents, currency=currency)
            )
        elif roll < 0.985:
            # Missing in source (orphan settlement)
            target_records.append(
                TransactionRecord(reference_id=ref_id, amount_cents=amount_cents, currency=currency)
            )
        else:
            # Duplicate in source or target
            source_records.append(
                TransactionRecord(reference_id=ref_id, amount_cents=amount_cents, currency=currency)
            )
            target_records.append(
                TransactionRecord(reference_id=ref_id, amount_cents=amount_cents, currency=currency)
            )
            if i % 2 == 0:
                source_records.append(
                    TransactionRecord(
                        reference_id=ref_id, amount_cents=amount_cents, currency=currency
                    )
                )
            else:
                target_records.append(
                    TransactionRecord(
                        reference_id=ref_id, amount_cents=amount_cents, currency=currency
                    )
                )

    return source_records, target_records
