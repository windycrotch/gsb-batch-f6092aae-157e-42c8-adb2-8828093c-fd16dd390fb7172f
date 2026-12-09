"""
Shard replay convergence (producer side, no Kafka/ClickHouse required).

Generates a local sample Parquet shard (valid + invalid rows mixed),
runs the real IngestionService pipeline over it three times with a
file-based checkpoint store, and verifies:

  - run 1 processes every batch; runs 2 and 3 skip every batch
  - valid/invalid/DLQ totals after 3 runs equal run 1's totals
    (nothing is counted twice during replay)
  - batch_ids are deterministic across runs
  - the rejected-records disk files converge (idempotent DLQ write)
  - a batch whose publish fails is NOT checkpointed and is
    reprocessed on the next run
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from etl.application.ingestion.batch_identity import compute_batch_id
from etl.application.ingestion.checkpoint import FileBatchCheckpointStore
from etl.application.services.ingestion_service import IngestionService
from etl.application.services.validation_service import ValidationService
from etl.domain.trip.services import TripDomainService
from etl.infrastructure.storage.parquet_reader import ParquetReader
from etl.infrastructure.storage.zone_lookup import CsvZoneRepository
from etl.runtime.shutdown import ShutdownHandler
from etl.utils.compression import list_rejected_files, read_jsonl_gz

FIXTURE_ZONE_CSV = Path(__file__).parents[3] / "fixtures" / "taxi_zone_lookup.csv"

_BASE_PICKUP = datetime(2024, 1, 15, 10, 0, 0, tzinfo=UTC)


def _valid_row(i: int) -> dict:
    pickup = _BASE_PICKUP + timedelta(minutes=i)
    return {
        "VendorID": 1,
        "tpep_pickup_datetime": pickup,
        "tpep_dropoff_datetime": pickup + timedelta(minutes=15),
        "passenger_count": 2.0,
        "trip_distance": 3.5,
        "RatecodeID": 1.0,
        "store_and_fwd_flag": "N",
        "PULocationID": 161,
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


def _bad_row(i: int) -> dict:
    """Dropoff before pickup + non-positive location id: schema-invalid."""
    row = _valid_row(i)
    row["tpep_dropoff_datetime"] = row["tpep_pickup_datetime"] - timedelta(hours=1)
    row["PULocationID"] = -1
    return row


def _write_shard(path: Path, total_rows: int, bad_ratio: float) -> None:
    rows = [
        _bad_row(i) if i % int(1 / bad_ratio) == 0 else _valid_row(i) for i in range(total_rows)
    ]
    columns: dict[str, list] = {}
    for key in rows[0]:
        columns[key] = [r[key] for r in rows]
    pq.write_table(pa.table(columns), path)


class _FakePublisher:
    """In-memory EventPublisher capturing every published message."""

    def __init__(self) -> None:
        self.messages: list[dict] = []
        self.flush_count = 0

    def publish_batch(self, topic: str, messages) -> None:
        self.messages.extend(messages)

    def flush(self, timeout: float = 30.0) -> int:
        self.flush_count += 1
        return 0


class _FakeDeadLetterService:
    """In-memory DeadLetterService capturing every record."""

    def __init__(self) -> None:
        self.records: list = []

    def send(self, record) -> None:
        self.records.append(record)

    def send_batch(self, records) -> None:
        self.records.extend(records)

    def flush(self) -> None:
        pass


@pytest.fixture(scope="module")
def zone_repository():
    repo = CsvZoneRepository(path=FIXTURE_ZONE_CSV)
    repo.load()
    return repo


def _run_ingestion(
    shard: Path,
    checkpoint_dir: Path,
    publisher: _FakePublisher,
    dlq: _FakeDeadLetterService,
    zone_repository,
    batch_size: int = 500,
) -> object:
    reader = ParquetReader(path=shard, batch_size=batch_size)
    service = IngestionService(
        reader=reader,
        domain_service=TripDomainService(zone_repository=zone_repository),
        publisher=publisher,
        dead_letter_service=dlq,
        topic="nyc-taxi-trips",
        shutdown_handler=ShutdownHandler(),
        validation_service=ValidationService(),
        checkpoint_store=FileBatchCheckpointStore(checkpoint_dir, reader.source_file),
    )
    return service.run()


def test_shard_replay_three_times_converges(tmp_path, zone_repository):
    shard = tmp_path / "sample_shard.parquet"
    total_rows, bad_ratio = 2000, 0.2
    _write_shard(shard, total_rows, bad_ratio)
    checkpoint_dir = tmp_path / "checkpoints"

    publisher = _FakePublisher()
    dlq = _FakeDeadLetterService()

    summaries = [
        _run_ingestion(shard, checkpoint_dir, publisher, dlq, zone_repository) for _ in range(3)
    ]

    first, second, third = summaries

    # Run 1 processed everything; nothing skipped.
    expected_valid = total_rows - int(total_rows * bad_ratio)
    assert first.total_batches == 4  # 2000 rows / 500 per batch
    assert first.total_valid == expected_valid
    assert first.total_skipped_batches == 0

    # Runs 2 and 3 skipped every batch -- nothing reprocessed.
    for summary in (second, third):
        assert summary.total_batches == 0
        assert summary.total_valid == 0
        assert summary.total_invalid == 0
        assert summary.total_skipped_batches == first.total_batches
        assert summary.total_skipped_rows == total_rows

    # Across all three runs, each trip was published exactly once and
    # each bad record dead-lettered exactly once.
    assert len(publisher.messages) == expected_valid
    assert len({m["trip_id"] for m in publisher.messages}) == expected_valid
    assert len(dlq.records) == int(total_rows * bad_ratio)

    # Every published message carries the deterministic batch_id of its
    # (source_file, seq) batch -- verifiable per batch for reconciliation.
    expected_ids = {compute_batch_id(shard.name, seq) for seq in range(1, 5)}
    assert {m["batch_id"] for m in publisher.messages} <= expected_ids


def test_failed_batch_is_not_checkpointed_and_reprocessed(tmp_path, zone_repository):
    shard = tmp_path / "sample_shard.parquet"
    _write_shard(shard, 1000, 0.2)
    checkpoint_dir = tmp_path / "checkpoints"

    failing_publisher = _FakePublisher()
    # Batch 2's publish blows up -> batch 2 must stay uncheckpointed.
    original_publish = failing_publisher.publish_batch
    calls = {"n": 0}

    def _flaky(topic, messages):
        calls["n"] += 1
        if calls["n"] == 2:
            raise RuntimeError("broker unavailable")
        original_publish(topic, messages)

    failing_publisher.publish_batch = _flaky

    with pytest.raises(RuntimeError):
        _run_ingestion(
            shard, checkpoint_dir, failing_publisher, _FakeDeadLetterService(), zone_repository
        )

    store = FileBatchCheckpointStore(checkpoint_dir, shard.name)
    assert store.is_completed(compute_batch_id(shard.name, 1)) is True
    assert store.is_completed(compute_batch_id(shard.name, 2)) is False

    # Replay: batch 1 is skipped, batch 2 is reprocessed.
    publisher2 = _FakePublisher()
    summary = _run_ingestion(
        shard, checkpoint_dir, publisher2, _FakeDeadLetterService(), zone_repository
    )

    assert summary.total_skipped_batches == 1
    assert summary.total_batches == 1
    # Batch 2's valid trips were published exactly once on the retry.
    assert len(publisher2.messages) == summary.total_valid


def test_dlq_disk_files_converge_on_replay(tmp_path, zone_repository):
    """
    End-to-end DLQ idempotency with the real KafkaDeadLetterPublisher's
    disk path (Kafka producer mocked out): replaying a batch rewrites
    the same file content instead of appending duplicates.
    """
    from unittest.mock import patch

    from etl.infrastructure.kafka.dead_letter_publisher import KafkaDeadLetterPublisher

    shard = tmp_path / "sample_shard.parquet"
    _write_shard(shard, 500, 0.2)
    rejected_dir = tmp_path / "rejected"

    with patch("etl.infrastructure.kafka.dead_letter_publisher.Producer"):
        dlq = KafkaDeadLetterPublisher(
            bootstrap_servers="localhost:9092",
            dlq_topic="dlq",
            rejected_dir=rejected_dir,
        )
        # No checkpoint store: both runs reprocess everything, exercising
        # the DLQ disk layer's own idempotency.
        for _ in range(2):
            reader = ParquetReader(path=shard, batch_size=500)
            IngestionService(
                reader=reader,
                domain_service=TripDomainService(zone_repository=zone_repository),
                publisher=_FakePublisher(),
                dead_letter_service=dlq,
                topic="nyc-taxi-trips",
                shutdown_handler=ShutdownHandler(),
                validation_service=ValidationService(),
            ).run()

    files = list_rejected_files(rejected_dir)
    assert len(files) == 1  # one batch -> one file
    records = read_jsonl_gz(files[0])
    # 20% of 500 rows rejected, exactly once each, despite two runs.
    assert len(records) == 100
    # Original content and batch identity preserved for reconciliation.
    assert all(r["batch_id"] for r in records)
    assert all(r["original_record"] for r in records)
