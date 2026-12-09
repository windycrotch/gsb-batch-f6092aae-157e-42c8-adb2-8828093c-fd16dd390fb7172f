from __future__ import annotations

from unittest.mock import patch

import pytest

from etl.domain.dead_letter.models import DeadLetterRecord, DeadLetterStage
from etl.infrastructure.kafka.dead_letter_publisher import KafkaDeadLetterPublisher


def _make_record(stage: DeadLetterStage = DeadLetterStage.VALIDATION) -> DeadLetterRecord:
    return DeadLetterRecord(
        original_record={"vendor_id": "1"},
        error_message="boom",
        error_type="ValueError",
        stage=stage,
        batch_id="batch-1",
        source_file="trips.parquet",
        trip_id="trip-1",
    )


@pytest.fixture
def publisher(tmp_path):
    with patch("etl.infrastructure.kafka.dead_letter_publisher.Producer"):
        return KafkaDeadLetterPublisher(
            bootstrap_servers="localhost:9092",
            dlq_topic="nyc-taxi-trips-dlq",
            rejected_dir=tmp_path,
        )


@patch("etl.infrastructure.kafka.dead_letter_publisher.write_jsonl_gz")
@patch("etl.infrastructure.kafka.dead_letter_publisher.dlq_records_total")
def test_send_increments_counter_with_stage_label(mock_counter, mock_write, publisher):
    record = _make_record(DeadLetterStage.ENRICHMENT)

    publisher.send(record)

    mock_counter.labels.assert_called_once_with(stage="enrichment")
    mock_counter.labels.return_value.inc.assert_called_once_with()


@patch("etl.infrastructure.kafka.dead_letter_publisher.write_jsonl_gz")
@patch("etl.infrastructure.kafka.dead_letter_publisher.dlq_records_total")
def test_send_batch_increments_counter_once_per_record(mock_counter, mock_write, publisher):
    records = [
        _make_record(DeadLetterStage.PARSING),
        _make_record(DeadLetterStage.PERSIST),
    ]

    publisher.send_batch(records)

    assert mock_counter.labels.call_count == 2
    mock_counter.labels.assert_any_call(stage="parsing")
    mock_counter.labels.assert_any_call(stage="persist")
    assert mock_counter.labels.return_value.inc.call_count == 2


@patch("etl.infrastructure.kafka.dead_letter_publisher.write_jsonl_gz")
@patch("etl.infrastructure.kafka.dead_letter_publisher.dlq_records_total")
def test_send_increments_counter_even_when_disk_write_fails(mock_counter, mock_write, publisher):
    mock_write.side_effect = OSError("disk full")

    publisher.send(_make_record())

    mock_counter.labels.return_value.inc.assert_called_once_with()


@patch("etl.infrastructure.kafka.dead_letter_publisher.write_jsonl_gz")
def test_send_writes_to_kafka_and_disk(mock_write, publisher):
    record = _make_record()

    publisher.send(record)

    publisher._producer.produce.assert_called_once()
    mock_write.assert_called_once()


# send_batch: batched Kafka flush + one atomic disk file per batch
def test_send_batch_flushes_kafka_once(publisher):
    records = [_make_record() for _ in range(50)]

    publisher.send_batch(records)

    assert publisher._producer.produce.call_count == 50
    # One flush for the whole batch, not one per record.
    publisher._producer.flush.assert_called_once()


def test_send_batch_writes_one_disk_file_per_batch(publisher, tmp_path):
    from etl.utils.compression import list_rejected_files, read_jsonl_gz

    records = [_make_record() for _ in range(20)]

    publisher.send_batch(records)

    files = list_rejected_files(tmp_path)
    assert len(files) == 1
    assert len(read_jsonl_gz(files[0])) == 20


def test_send_batch_disk_write_is_idempotent_on_replay(publisher, tmp_path):
    """Re-sending the same batch rewrites the file, never appends."""
    from etl.utils.compression import list_rejected_files, read_jsonl_gz

    records = [_make_record() for _ in range(20)]

    publisher.send_batch(records)
    publisher.send_batch(records)  # replay of the same batch

    files = list_rejected_files(tmp_path)
    assert len(files) == 1
    assert len(read_jsonl_gz(files[0])) == 20


def test_send_batch_groups_records_by_batch_id(publisher, tmp_path):
    from etl.domain.dead_letter.models import DeadLetterRecord, DeadLetterStage
    from etl.utils.compression import list_rejected_files

    records = [
        DeadLetterRecord(
            original_record={"x": 1},
            error_message="boom",
            error_type="ValueError",
            stage=DeadLetterStage.VALIDATION,
            batch_id=f"batch-{i % 2}",
            source_file="trips.parquet",
        )
        for i in range(10)
    ]

    publisher.send_batch(records)

    assert len(list_rejected_files(tmp_path)) == 2


def test_send_batch_empty_is_noop(publisher):
    publisher.send_batch([])
    publisher._producer.produce.assert_not_called()


def test_send_batch_never_raises_when_disk_fails(publisher):
    with patch(
        "etl.infrastructure.kafka.dead_letter_publisher.write_jsonl_gz_atomic",
        side_effect=OSError("disk full"),
    ):
        publisher.send_batch([_make_record()])  # must not raise
