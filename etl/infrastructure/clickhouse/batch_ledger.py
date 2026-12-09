"""
Consumer-side applied-batch ledger.

The consumer's exactly-once chain has one residual gap: if the process
dies after the ClickHouse insert but before the Kafka offset commit,
the batch is replayed on restart. ReplacingMergeTree deduplicates the
base table rows (same deterministic trip_id), but:

  - materialized views fire on every INSERT and would double-count, and
  - metrics (trips_persisted_total) would count the batch again.

The ledger closes that gap. Before inserting, the consumer checks
taxi.processed_batches for the batch's deterministic, content-derived
batch_id (see etl.runtime.batching.compute_content_batch_id). A replayed
batch that was already applied is skipped -- offsets are committed
without re-inserting.

Crash windows (ClickHouse has no multi-table transactions):
  - insert trips OK, crash before ledger mark -> replay re-inserts;
    base table converges via ReplacingMergeTree. This is the residual
    at-least-once window, bounded to one crash-interval.
  - ledger mark OK, crash before offset commit -> replay sees the
    ledger entry and skips the insert. Converged.

Ordering is therefore: insert trips FIRST, mark ledger SECOND, commit
Kafka offset LAST. Never mark before inserting (that would lose data).
"""

from __future__ import annotations

import logging
from abc import ABC, abstractmethod

from etl.infrastructure.clickhouse.client import ClickHouseClient

logger = logging.getLogger(__name__)


class BatchLedger(ABC):
    """Abstract interface for tracking applied batches on the consumer side."""

    @abstractmethod
    def is_applied(self, batch_id: str) -> bool:
        """True if this batch_id has already been fully persisted."""

    @abstractmethod
    def mark_applied(self, batch_id: str, row_count: int, source: str) -> None:
        """Record a batch as fully persisted. Must be idempotent."""


class ClickHouseBatchLedger(BatchLedger):
    """
    BatchLedger backed by the taxi.processed_batches ClickHouse table.

    The table uses ReplacingMergeTree(applied_at) ORDER BY batch_id, so
    marking the same batch twice collapses to one row. Lookups use FINAL
    so a just-written mark is visible even before background merges.
    """

    TABLE = "taxi.processed_batches"

    def __init__(self, client: ClickHouseClient, table: str | None = None) -> None:
        self._client = client
        self._table = table or self.TABLE

    def is_applied(self, batch_id: str) -> bool:
        result = self._client.execute(
            f"SELECT count() FROM {self._table} FINAL WHERE batch_id = %(batch_id)s",
            {"batch_id": batch_id},
        )
        applied = bool(result and int(result[0][0]) > 0)
        if applied:
            logger.info(
                "Batch already applied, skipping insert",
                extra={"batch_id": batch_id},
            )
        return applied

    def mark_applied(self, batch_id: str, row_count: int, source: str) -> None:
        self._client.execute_many(
            f"INSERT INTO {self._table} (batch_id, row_count, source) VALUES",
            [(batch_id, row_count, source)],
        )
        logger.debug(
            "Batch marked as applied",
            extra={"batch_id": batch_id, "row_count": row_count, "source": source},
        )


class InMemoryBatchLedger(BatchLedger):
    """
    Non-durable ledger for tests and single-process verification.

    NOT suitable for production: it forgets everything on restart, which
    is exactly when the ledger matters. Use ClickHouseBatchLedger there.
    """

    def __init__(self) -> None:
        self._applied: dict[str, tuple[int, str]] = {}

    def is_applied(self, batch_id: str) -> bool:
        return batch_id in self._applied

    def mark_applied(self, batch_id: str, row_count: int, source: str) -> None:
        self._applied[batch_id] = (row_count, source)

    def __len__(self) -> int:
        return len(self._applied)
