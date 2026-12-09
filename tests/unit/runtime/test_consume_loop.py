"""
Consume-loop semantics: persist-then-commit, drain deadline, failure replay.

These tests use plain fakes -- no Kafka, no ClickHouse -- so the
exactly-once and graceful-shutdown guarantees are verified deterministically.
"""

from __future__ import annotations

import time

from etl.runtime.batching import AccumulatedBatch
from etl.runtime.consume_loop import PersistOutcome, run_consume_loop
from etl.runtime.shutdown import ShutdownHandler


def _batch(n: int, batch_id: str | None = None) -> AccumulatedBatch:
    return AccumulatedBatch(
        rows=[{"trip_id": f"{batch_id or 'b'}-{i}"} for i in range(n)],
        batch_id=batch_id or f"batch-{n}",
        source="kafka",
    )


class _Recorder:
    """Fake sink + commit log preserving call order."""

    def __init__(self) -> None:
        self.events: list[tuple[str, str]] = []
        self.fail_on: set[str] = set()

    def persist(self, batch: AccumulatedBatch) -> PersistOutcome:
        if batch.batch_id in self.fail_on:
            raise RuntimeError(f"sink down on {batch.batch_id}")
        self.events.append(("persist", batch.batch_id))
        return PersistOutcome.APPLIED

    def commit(self) -> None:
        self.events.append(("commit", ""))

    def persisted_ids(self) -> list[str]:
        return [bid for kind, bid in self.events if kind == "persist"]

    def commit_count(self) -> int:
        return sum(1 for kind, _ in self.events if kind == "commit")


# Happy path
def test_every_batch_persisted_then_committed_in_order():
    rec = _Recorder()
    handler = ShutdownHandler()
    batches = [_batch(3, "b1"), _batch(3, "b2"), _batch(3, "b3")]

    stats = run_consume_loop(iter(batches), rec.persist, rec.commit, handler)

    assert stats.batches_applied == 3
    assert rec.events == [
        ("persist", "b1"),
        ("commit", ""),
        ("persist", "b2"),
        ("commit", ""),
        ("persist", "b3"),
        ("commit", ""),
    ]


# Failure: no commit, loop stops, batch left for replay
def test_failed_batch_is_not_committed_and_loop_stops():
    rec = _Recorder()
    rec.fail_on.add("b2")
    handler = ShutdownHandler()
    batches = [_batch(2, "b1"), _batch(2, "b2"), _batch(2, "b3")]

    stats = run_consume_loop(iter(batches), rec.persist, rec.commit, handler)

    assert stats.batches_applied == 1
    assert stats.batches_failed == 1
    # b2 was attempted but never committed; b3 was never touched.
    assert rec.persisted_ids() == ["b1"]
    assert rec.commit_count() == 1
    # Shutdown requested so the process exits and replays b2 on restart.
    assert handler.is_shutdown_requested is True


# Skipped (already applied) batches still get their offset committed
def test_skipped_batch_still_commits_offset():
    rec = _Recorder()
    handler = ShutdownHandler()

    def _persist_skip(batch: AccumulatedBatch) -> PersistOutcome:
        rec.events.append(("persist", batch.batch_id))
        return PersistOutcome.SKIPPED_ALREADY_APPLIED

    stats = run_consume_loop(iter([_batch(2, "b1")]), _persist_skip, rec.commit, handler)

    assert stats.batches_skipped == 1
    assert stats.batches_applied == 0
    # Offset MUST be committed for skipped batches, otherwise the
    # consumer would replay the same already-applied batch forever.
    assert rec.commit_count() == 1


# Drain deadline
def test_shutdown_within_deadline_drains_remaining_batches():
    rec = _Recorder()
    handler = ShutdownHandler()
    handler.request_shutdown()  # signal arrives before the loop starts

    stats = run_consume_loop(
        iter([_batch(2, "b1"), _batch(2, "b2")]),
        rec.persist,
        rec.commit,
        handler,
        drain_timeout_seconds=10.0,
    )

    # Within budget: both batches drained and committed.
    assert stats.batches_applied == 2
    assert stats.batches_abandoned == 0
    assert rec.commit_count() == 2


def test_batches_after_deadline_are_abandoned_uncommitted():
    rec = _Recorder()
    handler = ShutdownHandler()

    # Simulate a shutdown that happened long ago by backdating the
    # trigger timestamp beyond the drain budget.
    handler.request_shutdown()
    handler._triggered_at = time.monotonic() - 30.0

    batches = [_batch(2, "b1"), _batch(2, "b2")]
    stats = run_consume_loop(
        iter(batches),
        rec.persist,
        rec.commit,
        handler,
        drain_timeout_seconds=10.0,
    )

    # Nothing persisted, nothing committed: the batches stay
    # uncommitted in Kafka and replay on the next start.
    assert stats.batches_applied == 0
    assert stats.batches_abandoned == 1
    assert rec.persisted_ids() == []
    assert rec.commit_count() == 0


def test_slow_persist_exceeding_deadline_abandons_following_batch():
    rec = _Recorder()
    handler = ShutdownHandler()

    def _slow_persist(batch: AccumulatedBatch) -> PersistOutcome:
        if batch.batch_id == "b1":
            # Signal arrives while b1 is in flight; b1 must still
            # complete fully (no half-batch visibility).
            handler.request_shutdown()
            handler._triggered_at = time.monotonic() - 30.0
        return rec.persist(batch)

    stats = run_consume_loop(
        iter([_batch(2, "b1"), _batch(2, "b2")]),
        _slow_persist,
        rec.commit,
        handler,
        drain_timeout_seconds=10.0,
    )

    # b1 (in flight when the signal arrived) completed AND committed.
    # b2 was abandoned uncommitted.
    assert rec.persisted_ids() == ["b1"]
    assert rec.commit_count() == 1
    assert stats.batches_applied == 1
    assert stats.batches_abandoned == 1


def test_no_shutdown_means_no_deadline_checks():
    rec = _Recorder()
    handler = ShutdownHandler()
    batches = [_batch(1, f"b{i}") for i in range(5)]

    stats = run_consume_loop(
        iter(batches), rec.persist, rec.commit, handler, drain_timeout_seconds=0.0
    )

    # drain_timeout=0 must not matter when no shutdown was requested.
    assert stats.batches_applied == 5


def test_batch_expected_to_overrun_budget_is_not_started():
    """
    A batch whose estimated duration (from the previous batch) would push
    the drain past the deadline must not be started -- the drain itself
    stays within the budget instead of overshooting by one batch.
    """
    rec = _Recorder()
    handler = ShutdownHandler()

    def _persist(batch: AccumulatedBatch) -> PersistOutcome:
        if not handler.is_shutdown_requested:
            # Signal arrives while b1 is in flight; b1 takes 6s.
            handler.request_shutdown()
            time.sleep(0.2)  # stand-in for a slow persist
        return rec.persist(batch)

    batches = [_batch(2, "b1"), _batch(2, "b2"), _batch(2, "b3")]
    started = time.monotonic()
    stats = run_consume_loop(
        iter(batches),
        persist=_persist,
        commit=rec.commit,
        shutdown_handler=handler,
        drain_timeout_seconds=0.3,
    )
    elapsed = time.monotonic() - started

    # b1 completed in-flight; b2 (estimated 0.2s+ remaining budget) would
    # overrun the 0.3s deadline, so b2/b3 were abandoned uncommitted.
    assert rec.persisted_ids() == ["b1"]
    assert rec.commit_count() == 1
    assert stats.batches_abandoned >= 1
    assert elapsed < 1.0
