"""
Consumer-side batch persistence with exactly-once effect.

BatchPersistHandler applies one accumulated Kafka batch to ClickHouse:

  1. Deduplicate rows within the batch by trip_id (the producer already
     deduplicates, but a Kafka replay can re-accumulate overlapping
     message sets into one batch -- belt and braces).
  2. Check the applied-batch ledger. A batch whose deterministic,
     content-derived batch_id is already recorded is skipped: no
     insert, no metrics. This is what stops a replayed batch from
     being counted twice.
  3. Insert the rows, then mark the ledger. Insert-then-mark ordering
     means a crash between the two replays the insert (converges via
     ReplacingMergeTree), never loses it.

Offset commits are the caller's job: commit only after handle() returns
APPLIED or SKIPPED. If handle() raises, the offset must NOT be committed
so the batch replays on restart.
"""

from __future__ import annotations

import logging
from typing import Any

from etl.domain.trip.repositories import TripRepository
from etl.infrastructure.clickhouse.batch_ledger import BatchLedger
from etl.infrastructure.monitoring.metrics import (
    batch_size_histogram,
    batches_skipped_total,
    trips_persisted_total,
)
from etl.runtime.batching import AccumulatedBatch
from etl.runtime.consume_loop import PersistOutcome

logger = logging.getLogger(__name__)

__all__ = ["BatchPersistHandler", "PersistOutcome"]


def _dedup_by_trip_id(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """
    Remove duplicate trip_ids within one batch, keeping first occurrence.

    Rows without a trip_id are always kept (they cannot be deduplicated
    safely). Order is preserved.
    """
    seen: set[str] = set()
    unique: list[dict[str, Any]] = []
    for row in rows:
        trip_id = row.get("trip_id")
        if trip_id is None:
            unique.append(row)
            continue
        if trip_id in seen:
            continue
        seen.add(trip_id)
        unique.append(row)
    return unique


class BatchPersistHandler:
    """
    Applies accumulated Kafka batches to ClickHouse idempotently.

    Usage:
        handler = BatchPersistHandler(repository, ledger)
        for batch in consumer.consume_batches(shutdown):
            result = handler.handle(batch)
            consumer.commit()   # only after handle() returned
    """

    def __init__(self, repository: TripRepository, ledger: BatchLedger) -> None:
        self._repository = repository
        self._ledger = ledger

    def handle(self, batch: AccumulatedBatch) -> PersistOutcome:
        """
        Persist one batch. Returns the outcome for logging/metrics.

        Raises on infrastructure failure (ClickHouse unreachable, ledger
        write failed). The caller must not commit Kafka offsets when this
        raises -- the batch will be replayed.
        """
        rows = _dedup_by_trip_id(batch.rows)

        if self._ledger.is_applied(batch.batch_id):
            batches_skipped_total.labels(reason="ledger").inc()
            logger.info(
                "Batch already applied -- skipping insert, committing offset",
                extra={
                    "batch_id": batch.batch_id,
                    "size": batch.size,
                    "deduped_rows": len(rows),
                },
            )
            return PersistOutcome.SKIPPED_ALREADY_APPLIED

        self._repository.save_batch_from_dicts(rows)
        self._ledger.mark_applied(
            batch_id=batch.batch_id,
            row_count=len(rows),
            source=batch.source,
        )

        # Metrics only after persistence is confirmed -- a batch that
        # will be replayed must not inflate throughput counters.
        batch_size_histogram.observe(batch.size)
        trips_persisted_total.inc(len(rows))

        logger.info(
            "Batch persisted",
            extra={
                "batch_id": batch.batch_id,
                "size": batch.size,
                "deduped_rows": len(rows),
            },
        )
        return PersistOutcome.APPLIED
