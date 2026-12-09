from __future__ import annotations

import uuid

import pytest

from etl.application.ingestion.batch_identity import compute_batch_id
from etl.runtime.batching import compute_content_batch_id


# Producer-side deterministic batch identity
def test_compute_batch_id_is_deterministic():
    a = compute_batch_id("yellow_tripdata_2024-01.parquet", 1)
    b = compute_batch_id("yellow_tripdata_2024-01.parquet", 1)
    assert a == b


def test_compute_batch_id_is_valid_uuid():
    batch_id = compute_batch_id("shard.parquet", 7)
    # Must parse as a UUID so downstream UUID parsing keeps working.
    assert str(uuid.UUID(batch_id)) == batch_id


def test_compute_batch_id_differs_per_sequence():
    ids = {compute_batch_id("shard.parquet", seq) for seq in range(1, 50)}
    assert len(ids) == 49


def test_compute_batch_id_differs_per_source_file():
    a = compute_batch_id("shard_a.parquet", 1)
    b = compute_batch_id("shard_b.parquet", 1)
    assert a != b


def test_compute_batch_id_rejects_non_positive_seq():
    with pytest.raises(ValueError):
        compute_batch_id("shard.parquet", 0)


# Consumer-side content-derived batch identity
def test_content_batch_id_same_rows_same_id():
    rows = [{"trip_id": "t1"}, {"trip_id": "t2"}]
    assert compute_content_batch_id(rows) == compute_content_batch_id(list(rows))


def test_content_batch_id_differs_for_different_rows():
    a = compute_content_batch_id([{"trip_id": "t1"}])
    b = compute_content_batch_id([{"trip_id": "t2"}])
    assert a != b


def test_content_batch_id_order_sensitive():
    a = compute_content_batch_id([{"trip_id": "t1"}, {"trip_id": "t2"}])
    b = compute_content_batch_id([{"trip_id": "t2"}, {"trip_id": "t1"}])
    assert a != b


def test_content_batch_id_handles_rows_without_trip_id():
    rows = [{"vendor_id": "CMT", "fare": 10.0}]
    # Must not raise and must be deterministic.
    assert compute_content_batch_id(rows) == compute_content_batch_id([dict(rows[0])])


def test_content_batch_id_empty_rows():
    assert isinstance(compute_content_batch_id([]), str)
