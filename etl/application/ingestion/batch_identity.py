"""
Deterministic batch identity.

A batch is the smallest replayable unit of the pipeline. For replay to
converge, the SAME batch must get the SAME batch_id every time the shard
is replayed -- a random UUID per run makes replays look like brand-new
batches and is the root cause of inflated totals after a re-run.

Two flavours of deterministic identity exist in the pipeline:

  1. Producer side (this module): derived from
     (source_file, batch_sequence). Re-reading the same Parquet shard
     with the same batch size yields the same sequence of batch_ids,
     so the checkpoint store can recognise already-completed batches.

  2. Consumer side (etl.runtime.batching.compute_content_batch_id):
     derived from the accumulated rows themselves, so a Kafka replay
     that re-accumulates the same messages recognises the batch.
"""

from __future__ import annotations

import uuid

# Fixed namespace for all producer batch_ids. Using uuid5 (SHA-1 based
# name UUID) keeps batch_id a well-formed UUID string, so downstream
# consumers that parse it as a UUID keep working.
_BATCH_NAMESPACE = uuid.uuid5(uuid.NAMESPACE_URL, "nyc-taxi-etl/batch")


def compute_batch_id(source_file: str, batch_seq: int) -> str:
    """
    Return the deterministic batch_id for one Parquet batch.

    Args:
        source_file: Name of the source Parquet shard (e.g.
                     "yellow_tripdata_2024-01.parquet").
        batch_seq:   1-based sequence number of the batch within the
                     shard, assigned in read order.

    The same (source_file, batch_seq) pair always produces the same
    UUID, across processes and across replays. Different shards or
    different sequence numbers never collide (uuid5 / SHA-1).
    """
    if batch_seq < 1:
        raise ValueError(f"batch_seq must be >= 1, got {batch_seq}")
    return str(uuid.uuid5(_BATCH_NAMESPACE, f"{source_file}/batch/{batch_seq}"))
