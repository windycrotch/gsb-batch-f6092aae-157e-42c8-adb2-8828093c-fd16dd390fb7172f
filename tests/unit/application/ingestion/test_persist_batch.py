"""
Consumer-side batch persistence semantics.

Verifies the exactly-once chain:
  - a batch is inserted then recorded in the ledger (never the reverse)
  - a replayed batch (same deterministic batch_id) is skipped, not re-inserted
  - within-batch duplicate trip_ids are collapsed before insert
  - a failing insert propagates so the caller does NOT commit offsets
"""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest

from etl.application.ingestion.persist_batch import BatchPersistHandler, PersistOutcome
from etl.infrastructure.clickhouse.batch_ledger import InMemoryBatchLedger
from etl.runtime.batching import AccumulatedBatch, compute_content_batch_id


def _batch(rows: list[dict], batch_id: str | None = None) -> AccumulatedBatch:
    return AccumulatedBatch(
        rows=rows,
        batch_id=batch_id or compute_content_batch_id(rows),
        source="kafka",
    )


def _rows(n: int, prefix: str = "t") -> list[dict]:
    return [{"trip_id": f"{prefix}-{i}", "total_amount": 10.0} for i in range(n)]


def _make_handler() -> tuple[BatchPersistHandler, MagicMock, InMemoryBatchLedger]:
    repository = MagicMock()
    ledger = InMemoryBatchLedger()
    return BatchPersistHandler(repository=repository, ledger=ledger), repository, ledger


def test_applied_batch_is_inserted_and_marked():
    handler, repository, ledger = _make_handler()
    batch = _batch(_rows(5))

    outcome = handler.handle(batch)

    assert outcome == PersistOutcome.APPLIED
    repository.save_batch_from_dicts.assert_called_once()
    assert ledger.is_applied(batch.batch_id) is True


def test_replayed_batch_is_skipped_not_reinserted():
    handler, repository, _ = _make_handler()
    rows = _rows(5)

    assert handler.handle(_batch(rows)) == PersistOutcome.APPLIED
    # Kafka replay: same messages re-accumulated -> same content batch_id.
    assert handler.handle(_batch(list(rows))) == PersistOutcome.SKIPPED_ALREADY_APPLIED

    # Insert happened exactly once across both deliveries.
    assert repository.save_batch_from_dicts.call_count == 1


def test_replay_three_times_counts_once():
    handler, repository, _ = _make_handler()
    rows = _rows(2000)
    batch_id = compute_content_batch_id(rows)

    outcomes = [handler.handle(_batch(rows, batch_id)) for _ in range(3)]

    assert outcomes == [
        PersistOutcome.APPLIED,
        PersistOutcome.SKIPPED_ALREADY_APPLIED,
        PersistOutcome.SKIPPED_ALREADY_APPLIED,
    ]
    assert repository.save_batch_from_dicts.call_count == 1


def test_within_batch_duplicates_collapsed_before_insert():
    handler, repository, _ = _make_handler()
    rows = [{"trip_id": "t1"}, {"trip_id": "t1"}, {"trip_id": "t2"}]

    handler.handle(_batch(rows))

    inserted = repository.save_batch_from_dicts.call_args[0][0]
    assert [r["trip_id"] for r in inserted] == ["t1", "t2"]


def test_rows_without_trip_id_are_kept():
    handler, repository, _ = _make_handler()
    rows = [{"vendor_id": "CMT"}, {"vendor_id": "CMT"}]

    handler.handle(_batch(rows))

    inserted = repository.save_batch_from_dicts.call_args[0][0]
    assert len(inserted) == 2


def test_insert_failure_propagates_and_nothing_is_marked():
    handler, repository, ledger = _make_handler()
    repository.save_batch_from_dicts.side_effect = RuntimeError("clickhouse down")
    batch = _batch(_rows(3))

    with pytest.raises(RuntimeError):
        handler.handle(batch)

    # No ledger mark -> the replay will re-attempt the insert.
    assert ledger.is_applied(batch.batch_id) is False


def test_ledger_marked_after_insert_not_before():
    """Ordering: rows must hit the table before the batch is marked applied."""
    handler, repository, ledger = _make_handler()
    call_order: list[str] = []
    repository.save_batch_from_dicts.side_effect = lambda rows: call_order.append("insert")

    batch = _batch(_rows(2))
    original_mark = ledger.mark_applied

    def _spy_mark(**kwargs):
        call_order.append("mark")
        original_mark(**kwargs)

    ledger.mark_applied = _spy_mark  # type: ignore[method-assign]

    handler.handle(batch)

    assert call_order == ["insert", "mark"]


def test_ledger_failure_propagates():
    """If the ledger cannot be written, the batch must NOT be committed."""
    handler, repository, ledger = _make_handler()
    ledger.mark_applied = MagicMock(side_effect=RuntimeError("ledger down"))  # type: ignore[method-assign]

    with pytest.raises(RuntimeError):
        handler.handle(_batch(_rows(2)))
