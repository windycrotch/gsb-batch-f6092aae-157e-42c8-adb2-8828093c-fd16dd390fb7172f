from __future__ import annotations

import json

from etl.application.ingestion.checkpoint import (
    BatchCheckpoint,
    FileBatchCheckpointStore,
    NullCheckpointStore,
)


def _cp(batch_id: str, seq: int = 1) -> BatchCheckpoint:
    return BatchCheckpoint(
        batch_id=batch_id,
        batch_seq=seq,
        source_file="shard.parquet",
        row_count=100,
        valid_count=90,
        invalid_count=10,
    )


# NullCheckpointStore
def test_null_store_never_completes():
    store = NullCheckpointStore()
    store.mark_completed(_cp("b1"))
    assert store.is_completed("b1") is False
    assert store.completed_count() == 0


# FileBatchCheckpointStore basics
def test_mark_completed_then_is_completed(tmp_path):
    store = FileBatchCheckpointStore(tmp_path, "shard.parquet")
    assert store.is_completed("b1") is False
    store.mark_completed(_cp("b1"))
    assert store.is_completed("b1") is True
    assert store.completed_count() == 1


def test_checkpoints_survive_reload(tmp_path):
    """Durability: a new store instance (i.e. after restart) sees prior marks."""
    FileBatchCheckpointStore(tmp_path, "shard.parquet").mark_completed(_cp("b1"))
    reloaded = FileBatchCheckpointStore(tmp_path, "shard.parquet")
    assert reloaded.is_completed("b1") is True


def test_mark_is_idempotent(tmp_path):
    store = FileBatchCheckpointStore(tmp_path, "shard.parquet")
    store.mark_completed(_cp("b1"))
    store.mark_completed(_cp("b1"))
    assert store.completed_count() == 1


def test_separate_files_per_shard(tmp_path):
    a = FileBatchCheckpointStore(tmp_path, "shard_a.parquet")
    b = FileBatchCheckpointStore(tmp_path, "shard_b.parquet")
    a.mark_completed(_cp("b1"))
    assert a.is_completed("b1") is True
    assert b.is_completed("b1") is False


def test_corrupt_ledger_treated_as_empty(tmp_path):
    """A corrupt ledger must fail safe (reprocess), never crash the pipeline."""
    store = FileBatchCheckpointStore(tmp_path, "shard.parquet")
    store.path.write_text("{not json", encoding="utf-8")
    reloaded = FileBatchCheckpointStore(tmp_path, "shard.parquet")
    assert reloaded.is_completed("b1") is False
    assert reloaded.completed_count() == 0


def test_ledger_file_is_valid_json(tmp_path):
    store = FileBatchCheckpointStore(tmp_path, "shard.parquet")
    store.mark_completed(_cp("b1", seq=3))
    data = json.loads(store.path.read_text(encoding="utf-8"))
    assert data["b1"]["batch_seq"] == 3
    assert data["b1"]["valid_count"] == 90


def test_no_tmp_files_left_after_write(tmp_path):
    store = FileBatchCheckpointStore(tmp_path, "shard.parquet")
    store.mark_completed(_cp("b1"))
    leftovers = list(tmp_path.glob("*.tmp"))
    assert leftovers == []
