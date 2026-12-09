"""
Producer-side batch checkpoint ledger.

A batch is the smallest replayable unit. Once a batch has been fully
processed (validated, published to Kafka, dead-lettered) the checkpoint
store records it as completed. On a shard replay, completed batches are
skipped entirely -- not re-validated, not re-published, not re-dead-lettered
-- so:

  - Effective trip counts and DLQ counts after N replays equal the
    first run's counts.
  - Replays are fast: already-done batches cost one lookup each.

The checkpoint is written only AFTER the batch's effects are durable
(published + flushed, DLQ written). A crash mid-batch leaves the batch
unmarked, so the next run reprocesses it -- at-least-once at batch
granularity, converging to exactly-once effects via deterministic
trip_ids (ClickHouse ReplacingMergeTree) and idempotent DLQ disk writes.
"""

from __future__ import annotations

import contextlib
import json
import logging
import os
import tempfile
from abc import ABC, abstractmethod
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class BatchCheckpoint:
    """Record of one fully processed batch."""

    batch_id: str
    batch_seq: int
    source_file: str
    row_count: int
    valid_count: int
    invalid_count: int
    completed_at: str = field(default_factory=lambda: datetime.now(UTC).isoformat())


class BatchCheckpointStore(ABC):
    """
    Abstract interface for batch completion tracking.

    Implementations must make mark_completed() durable before returning
    -- an in-memory-only store would forget completed batches on the
    very restart that triggers a replay.
    """

    @abstractmethod
    def is_completed(self, batch_id: str) -> bool:
        """True if this batch was fully processed by a previous run."""

    @abstractmethod
    def mark_completed(self, checkpoint: BatchCheckpoint) -> None:
        """Durably record a batch as completed."""

    @abstractmethod
    def completed_count(self) -> int:
        """Number of batches recorded as completed."""


class NullCheckpointStore(BatchCheckpointStore):
    """
    No-op store: nothing is ever completed, nothing is skipped.

    Used when checkpointing is disabled (tests, ad-hoc single runs).
    """

    def is_completed(self, batch_id: str) -> bool:
        return False

    def mark_completed(self, checkpoint: BatchCheckpoint) -> None:
        pass

    def completed_count(self) -> int:
        return 0


class FileBatchCheckpointStore(BatchCheckpointStore):
    """
    JSON-file-backed checkpoint store, one file per source shard.

    Layout: <checkpoint_dir>/<sanitised source_file>.checkpoints.json

    The file holds a JSON object mapping batch_id -> checkpoint record.
    Writes are atomic (temp file + os.replace) so a crash mid-write
    cannot corrupt the ledger -- a corrupted ledger would either lose
    completions (harmless: batches replay) or invent them (data loss),
    so durability here is worth the fsync.

    The whole ledger is rewritten on each mark. Ledgers are small
    (one entry per Parquet batch -- thousands of entries at most), so
    the rewrite is cheap compared to the batch work itself.
    """

    def __init__(self, checkpoint_dir: Path | str, source_file: str) -> None:
        self._dir = Path(checkpoint_dir)
        self._dir.mkdir(parents=True, exist_ok=True)
        safe_name = source_file.replace("/", "_").replace("\\", "_")
        self._path = self._dir / f"{safe_name}.checkpoints.json"
        self._entries: dict[str, dict[str, Any]] = self._load()

    def _load(self) -> dict[str, dict[str, Any]]:
        if not self._path.exists():
            return {}
        try:
            data = json.loads(self._path.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError) as exc:
            # A corrupt ledger must not crash the pipeline. Treating all
            # batches as uncompleted reprocesses them -- safe because
            # downstream dedup (trip_id, batch ledger) converges.
            logger.error(
                "Checkpoint file unreadable, treating all batches as pending: %s",
                exc,
                extra={"path": str(self._path)},
            )
            return {}
        if not isinstance(data, dict):
            return {}
        return cast(dict[str, dict[str, Any]], data)

    def is_completed(self, batch_id: str) -> bool:
        return batch_id in self._entries

    def mark_completed(self, checkpoint: BatchCheckpoint) -> None:
        self._entries[checkpoint.batch_id] = asdict(checkpoint)
        self._persist()
        logger.debug(
            "Batch checkpoint recorded",
            extra={
                "batch_id": checkpoint.batch_id,
                "batch_seq": checkpoint.batch_seq,
                "path": str(self._path),
            },
        )

    def completed_count(self) -> int:
        return len(self._entries)

    def _persist(self) -> None:
        fd, tmp_name = tempfile.mkstemp(prefix=self._path.name + ".", suffix=".tmp", dir=self._dir)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                json.dump(self._entries, f, indent=1)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp_name, self._path)
        except BaseException:
            with contextlib.suppress(OSError):
                os.unlink(tmp_name)
            raise

    @property
    def path(self) -> Path:
        return self._path
