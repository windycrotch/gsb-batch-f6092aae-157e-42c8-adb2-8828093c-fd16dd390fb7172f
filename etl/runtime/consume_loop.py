"""
Testable consume loop: batch-at-a-time persistence with a drain deadline.

Extracted from the consumer entrypoint so the exactly-once and
graceful-shutdown semantics can be unit-tested without Kafka or
ClickHouse.

Semantics implemented here:

  - A batch is persisted, THEN its Kafka offset is committed. Never the
    other way round. A batch whose persistence fails is left uncommitted
    and replays on restart.
  - When shutdown is requested, the loop keeps draining (the batch source
    yields its final flushed batch) while the next batch is expected to
    finish inside the drain deadline -- measured from the moment the
    shutdown signal arrived, using the previous batch's persist duration
    as the estimate.
  - A batch that would overrun the deadline is abandoned WITHOUT
    persisting and WITHOUT committing. Abandoned batches stay
    uncommitted in Kafka and replay on the next start. No half-committed
    batch is ever visible: each batch is either fully persisted +
    committed, or fully uncommitted.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from enum import StrEnum

from etl.runtime.batching import AccumulatedBatch
from etl.runtime.shutdown import ShutdownHandler

logger = logging.getLogger(__name__)


class PersistOutcome(StrEnum):
    """Outcome of persisting one batch, as reported by the persist callable."""

    APPLIED = "applied"
    SKIPPED_ALREADY_APPLIED = "skipped_already_applied"


@dataclass
class ConsumeLoopStats:
    """Aggregate outcome of one consume-loop run."""

    batches_applied: int = 0
    batches_skipped: int = 0
    batches_failed: int = 0
    batches_abandoned: int = 0
    rows_persisted: int = 0


def run_consume_loop(
    batches: Iterable[AccumulatedBatch],
    persist: Callable[[AccumulatedBatch], object],
    commit: Callable[[], None],
    shutdown_handler: ShutdownHandler,
    drain_timeout_seconds: float = 10.0,
) -> ConsumeLoopStats:
    """
    Drive the persist-then-commit loop until the batch source is
    exhausted, persistence fails, or the drain deadline passes.

    Args:
        batches:               Iterator of accumulated batches (typically
                               KafkaConsumerAdapter.consume_batches()).
        persist:               Applies one batch to the sink. Must raise
                               on failure; must be idempotent per batch.
        commit:                Commits the Kafka offset for the last
                               yielded batch.
        shutdown_handler:      Provides the shutdown flag and the time
                               the signal arrived.
        drain_timeout_seconds: Max seconds after the shutdown signal
                               during which remaining batches are still
                               persisted. After that, batches are
                               abandoned uncommitted.

    Returns:
        ConsumeLoopStats with per-outcome batch counts.
    """
    stats = ConsumeLoopStats()
    last_persist_seconds = 0.0

    for batch in batches:
        if shutdown_handler.is_shutdown_requested:
            since = shutdown_handler.seconds_since_shutdown()
            # Budget check: only start the next batch if it is expected to
            # FINISH inside the drain budget, estimated from the previous
            # batch's persist duration. A batch already in flight always
            # completes; batches that would overrun are abandoned
            # uncommitted so the drain itself stays within the deadline.
            expected_finish = (since or 0.0) + last_persist_seconds
            if since is not None and expected_finish > drain_timeout_seconds:
                stats.batches_abandoned += 1
                logger.warning(
                    "Drain deadline would be exceeded -- batch left uncommitted for replay",
                    extra={
                        "batch_id": batch.batch_id,
                        "size": batch.size,
                        "drain_timeout_seconds": drain_timeout_seconds,
                        "seconds_since_shutdown": round(since, 3),
                        "last_persist_seconds": round(last_persist_seconds, 3),
                    },
                )
                break

        persist_started = time.monotonic()
        try:
            outcome = persist(batch)
        except Exception as exc:
            # Do NOT commit. Stop the loop so the process exits and the
            # uncommitted batch replays on restart, rather than spinning
            # on a broken sink.
            stats.batches_failed += 1
            logger.error(
                "Failed to persist batch -- offset not committed, will replay: %s",
                exc,
                exc_info=True,
                extra={"batch_id": batch.batch_id, "size": batch.size},
            )
            shutdown_handler.request_shutdown()
            break

        last_persist_seconds = time.monotonic() - persist_started
        commit()
        if outcome == PersistOutcome.SKIPPED_ALREADY_APPLIED:
            stats.batches_skipped += 1
        else:
            stats.batches_applied += 1
            stats.rows_persisted += batch.size

        logger.info(
            "Batch persisted and offset committed",
            extra={
                "batch_id": batch.batch_id,
                "size": batch.size,
                "batches_applied": stats.batches_applied,
            },
        )

    logger.info(
        "Consume loop finished",
        extra={
            "batches_applied": stats.batches_applied,
            "batches_skipped": stats.batches_skipped,
            "batches_failed": stats.batches_failed,
            "batches_abandoned": stats.batches_abandoned,
            "rows_persisted": stats.rows_persisted,
        },
    )
    return stats
