"""
Local verification harness for batch-level replay/shutdown semantics.

Generates a synthetic 2000-row shard with 20% bad records and verifies,
without Kafka or ClickHouse:

  1. Producer batch pipeline latency: P95 <= 800ms, P99 <= 1500ms
     (ValidationService + TripDomainService + DLQ disk write per batch).
  2. Shard replay convergence: 3 replays of the same shard; runs 2/3
     skip all completed batches; run-3 wall time <= 1.2x run-1.
  3. Consumer apply path: a replayed batch is skipped by the ledger,
     not re-inserted; persist+ledger latency for a 2000-row batch.
  4. Drain semantics: shutdown mid-drain abandons remaining batches
     uncommitted once the 10s budget is exceeded.

Run from the repo root:
    python scripts/benchmark_batch.py
"""

from __future__ import annotations

import statistics
import sys
import tempfile
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pyarrow as pa
import pyarrow.parquet as pq

from etl.application.ingestion.checkpoint import FileBatchCheckpointStore
from etl.application.ingestion.persist_batch import BatchPersistHandler
from etl.application.services.ingestion_service import IngestionService
from etl.application.services.validation_service import ValidationService
from etl.domain.trip.services import TripDomainService
from etl.infrastructure.clickhouse.batch_ledger import InMemoryBatchLedger
from etl.infrastructure.kafka.dead_letter_publisher import KafkaDeadLetterPublisher
from etl.infrastructure.storage.parquet_reader import ParquetReader
from etl.infrastructure.storage.zone_lookup import CsvZoneRepository
from etl.runtime.batching import AccumulatedBatch, compute_content_batch_id
from etl.runtime.consume_loop import run_consume_loop
from etl.runtime.shutdown import ShutdownHandler

TOTAL_ROWS = 2000
BAD_RATIO = 0.2
BATCH_SIZE = 2000  # one 2000-row batch per shard, matching the perf target
REPLAYS = 3
P95_BUDGET_MS = 800
P99_BUDGET_MS = 1500
REPLAY_RATIO_BUDGET = 1.2

_BASE = datetime(2024, 1, 15, 10, 0, 0, tzinfo=UTC)


def _row(i: int, bad: bool) -> dict:
    pickup = _BASE + timedelta(minutes=i)
    dropoff = pickup + timedelta(minutes=15)
    if bad:
        dropoff = pickup - timedelta(hours=1)  # schema-invalid
    return {
        "VendorID": 1,
        "tpep_pickup_datetime": pickup,
        "tpep_dropoff_datetime": dropoff,
        "passenger_count": 2.0,
        "trip_distance": 3.5,
        "RatecodeID": 1.0,
        "store_and_fwd_flag": "N",
        "PULocationID": 161 if not bad else -1,
        "DOLocationID": 236,
        "payment_type": 1,
        "fare_amount": 12.5,
        "extra": 1.0,
        "mta_tax": 0.5,
        "tip_amount": 3.0,
        "tolls_amount": 0.0,
        "improvement_surcharge": 0.3,
        "congestion_surcharge": 2.5,
        "airport_fee": 0.0,
        "total_amount": 19.8,
    }


def _write_shard(path: Path) -> None:
    rows = [_row(i, bad=(i % int(1 / BAD_RATIO) == 0)) for i in range(TOTAL_ROWS)]
    columns = {k: [r[k] for r in rows] for k in rows[0]}
    pq.write_table(pa.table(columns), path)


class _FakePublisher:
    def __init__(self) -> None:
        self.messages: list[dict] = []

    def publish_batch(self, topic, messages) -> None:
        self.messages.extend(messages)

    def flush(self, timeout: float = 30.0) -> int:
        return 0


class _FakeRepository:
    """Simulates a ClickHouse insert with realistic per-batch cost."""

    def __init__(self, insert_seconds: float = 0.0) -> None:
        self.inserted: list[dict] = []
        self.insert_calls = 0
        self._insert_seconds = insert_seconds

    def save_batch_from_dicts(self, rows) -> None:
        if self._insert_seconds:
            time.sleep(self._insert_seconds)
        self.insert_calls += 1
        self.inserted.extend(rows)


def _percentile(values: list[float], pct: float) -> float:
    ordered = sorted(values)
    rank = max(1, round(pct / 100 * len(ordered)))
    return ordered[min(rank, len(ordered)) - 1]


def check(name: str, ok: bool, detail: str) -> bool:
    status = "PASS" if ok else "FAIL"
    print(f"  [{status}] {name}: {detail}")
    return ok


def main() -> int:
    results: list[bool] = []
    workdir = Path(tempfile.mkdtemp(prefix="batch-verify-"))
    print(f"workdir: {workdir}\n")

    zone_csv = Path("tests/fixtures/taxi_zone_lookup.csv")
    zones = CsvZoneRepository(path=zone_csv)
    zones.load()

    shard = workdir / "sample_shard.parquet"
    _write_shard(shard)

    # ------------------------------------------------------------------
    print("1. Producer pipeline: 2000-row batch, 20% bad, latency budgets")
    publisher = _FakePublisher()
    with patch("etl.infrastructure.kafka.dead_letter_publisher.Producer"):
        dlq = KafkaDeadLetterPublisher(
            bootstrap_servers="unused:9092",
            dlq_topic="dlq",
            rejected_dir=workdir / "rejected",
        )
        reader = ParquetReader(path=shard, batch_size=BATCH_SIZE)
        service = IngestionService(
            reader=reader,
            domain_service=TripDomainService(zone_repository=zones),
            publisher=publisher,
            dead_letter_service=dlq,
            topic="trips",
            shutdown_handler=ShutdownHandler(),
            validation_service=ValidationService(),
        )
        started = time.perf_counter()
        summary = service.run()
        first_run_ms = (time.perf_counter() - started) * 1000
        print(f"  first full run: {first_run_ms:.0f}ms")

    # Per-batch durations are not directly exposed; approximate with
    # repeated single-batch runs for the percentile sample.
    latencies_ms: list[float] = []
    with patch("etl.infrastructure.kafka.dead_letter_publisher.Producer"):
        for _ in range(25):
            dlq = KafkaDeadLetterPublisher(
                bootstrap_servers="unused:9092",
                dlq_topic="dlq",
                rejected_dir=workdir / "rejected-perf",
            )
            reader = ParquetReader(path=shard, batch_size=BATCH_SIZE)
            svc = IngestionService(
                reader=reader,
                domain_service=TripDomainService(zone_repository=zones),
                publisher=_FakePublisher(),
                dead_letter_service=dlq,
                topic="trips",
                shutdown_handler=ShutdownHandler(),
                validation_service=ValidationService(),
            )
            t0 = time.perf_counter()
            svc.run()
            latencies_ms.append((time.perf_counter() - t0) * 1000)

    p95 = _percentile(latencies_ms, 95)
    p99 = _percentile(latencies_ms, 99)
    print(
        f"  batch latency ms: min={min(latencies_ms):.0f} "
        f"median={statistics.median(latencies_ms):.0f} "
        f"p95={p95:.0f} p99={p99:.0f}"
    )
    results.append(check("P95 <= 800ms", p95 <= P95_BUDGET_MS, f"p95={p95:.0f}ms"))
    results.append(check("P99 <= 1500ms", p99 <= P99_BUDGET_MS, f"p99={p99:.0f}ms"))
    results.append(
        check(
            "valid/invalid counts",
            summary.total_valid == 1600 and summary.total_schema_rejected == 400,
            f"valid={summary.total_valid} rejected={summary.total_schema_rejected}",
        )
    )

    # ------------------------------------------------------------------
    print("\n2. Shard replay convergence (3 runs, checkpointed)")
    replay_times: list[float] = []
    replay_summaries = []
    checkpoint_dir = workdir / "checkpoints"
    with patch("etl.infrastructure.kafka.dead_letter_publisher.Producer"):
        for _ in range(REPLAYS):
            dlq = KafkaDeadLetterPublisher(
                bootstrap_servers="unused:9092",
                dlq_topic="dlq",
                rejected_dir=workdir / "rejected-replay",
            )
            reader = ParquetReader(path=shard, batch_size=BATCH_SIZE)
            svc = IngestionService(
                reader=reader,
                domain_service=TripDomainService(zone_repository=zones),
                publisher=_FakePublisher(),
                dead_letter_service=dlq,
                topic="trips",
                shutdown_handler=ShutdownHandler(),
                validation_service=ValidationService(),
                checkpoint_store=FileBatchCheckpointStore(checkpoint_dir, shard.name),
            )
            t0 = time.perf_counter()
            replay_summaries.append(svc.run())
            replay_times.append(time.perf_counter() - t0)

    s1, s2, s3 = replay_summaries
    results.append(
        check(
            "run 1 processes all rows",
            s1.total_valid == 1600 and s1.total_skipped_batches == 0,
            f"valid={s1.total_valid} skipped={s1.total_skipped_batches}",
        )
    )
    results.append(
        check(
            "runs 2/3 skip all batches",
            s2.total_skipped_batches == s1.total_batches
            and s3.total_skipped_batches == s1.total_batches
            and s2.total_valid == 0
            and s3.total_valid == 0,
            f"skipped run2={s2.total_skipped_batches} run3={s3.total_skipped_batches}",
        )
    )
    ratio = replay_times[2] / replay_times[0] if replay_times[0] > 0 else 0.0
    print(
        f"  replay wall time: run1={replay_times[0] * 1000:.0f}ms "
        f"run2={replay_times[1] * 1000:.0f}ms run3={replay_times[2] * 1000:.0f}ms "
        f"(ratio {ratio:.3f})"
    )
    results.append(
        check(
            "run 3 <= 1.2x run 1",
            ratio <= REPLAY_RATIO_BUDGET,
            f"ratio={ratio:.3f}",
        )
    )

    # ------------------------------------------------------------------
    print("\n3. Consumer apply path: replayed batch is skipped, not re-counted")
    rows = publisher.messages  # real trip dicts from step 1 (1600 rows)
    ledger = InMemoryBatchLedger()
    repo = _FakeRepository()
    handler = BatchPersistHandler(repo, ledger)
    batch = AccumulatedBatch(
        rows=list(rows),
        batch_id=compute_content_batch_id(rows),
        source="kafka",
    )

    t0 = time.perf_counter()
    handler.handle(batch)
    apply_ms = (time.perf_counter() - t0) * 1000
    outcomes = [handler.handle(batch) for _ in range(2)]

    results.append(
        check(
            "inserted exactly once across 3 deliveries",
            repo.insert_calls == 1 and all(str(o) == "skipped_already_applied" for o in outcomes),
            f"insert_calls={repo.insert_calls} outcomes={[str(o) for o in outcomes]}",
        )
    )
    results.append(
        check(
            "consumer apply latency",
            apply_ms <= P95_BUDGET_MS,
            f"{apply_ms:.1f}ms for {len(rows)} rows",
        )
    )

    # ------------------------------------------------------------------
    print("\n4. Drain semantics: 10s budget, slow sink, no half-committed batch")
    handler2 = ShutdownHandler()
    slow_repo = _FakeRepository(insert_seconds=6.0)
    commits: list[str] = []

    batches = [
        AccumulatedBatch(
            rows=[{"trip_id": f"d{i}-{j}"} for j in range(10)],
            batch_id=f"drain-{i}",
            source="kafka",
        )
        for i in range(3)
    ]

    def _persist_and_signal(b):
        # Signal arrives while the first batch is in flight.
        if not handler2.is_shutdown_requested:
            handler2.request_shutdown()
        slow_repo.save_batch_from_dicts(b.rows)
        return "applied"

    t0 = time.perf_counter()
    stats = run_consume_loop(
        iter(batches),
        persist=_persist_and_signal,
        commit=lambda: commits.append("c"),
        shutdown_handler=handler2,
        drain_timeout_seconds=10.0,
    )
    drain_s = time.perf_counter() - t0

    results.append(
        check(
            "in-flight batch completed and committed",
            stats.batches_applied == 1 and len(commits) == 1,
            f"applied={stats.batches_applied} commits={len(commits)}",
        )
    )
    results.append(
        check(
            "remaining batches abandoned uncommitted",
            stats.batches_abandoned >= 1 and len(commits) == stats.batches_applied,
            f"abandoned={stats.batches_abandoned}",
        )
    )
    results.append(
        check(
            "drain finished within ~10s budget",
            drain_s <= 11.5,
            f"drain={drain_s:.1f}s",
        )
    )

    print("\n" + ("ALL CHECKS PASSED" if all(results) else "SOME CHECKS FAILED"))
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
