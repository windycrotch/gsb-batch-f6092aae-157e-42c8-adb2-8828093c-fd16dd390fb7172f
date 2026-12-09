from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from etl.application import EventPublisher
from etl.application.ingestion.batch_identity import compute_batch_id
from etl.application.ingestion.checkpoint import (
    BatchCheckpoint,
    BatchCheckpointStore,
    NullCheckpointStore,
)
from etl.application.services.validation_service import ValidationService
from etl.domain.dead_letter.models import DeadLetterRecord, DeadLetterStage
from etl.domain.dead_letter.services import DeadLetterService
from etl.domain.trip.services import TripDomainService
from etl.infrastructure.monitoring.metrics import (
    batches_skipped_total,
    trips_processed_total,
)
from etl.infrastructure.storage.parquet_reader import ParquetReader
from etl.observability.correlation import BatchCorrelationContext
from etl.runtime.shutdown import ShutdownHandler

if TYPE_CHECKING:
    pass

logger = logging.getLogger(__name__)


@dataclass
class IngestionSummary:
    """Aggregated stats for a completed ingestion run."""

    source_file: str
    total_batches: int = 0
    total_rows: int = 0
    total_valid: int = 0
    total_invalid: int = 0
    total_schema_rejected: int = 0
    total_skipped_batches: int = 0
    total_skipped_rows: int = 0
    started_at: datetime = field(default_factory=lambda: datetime.now(UTC))
    finished_at: datetime | None = None

    @property
    def reject_rate(self) -> float:
        if self.total_rows == 0:
            return 0.0
        return (self.total_invalid + self.total_schema_rejected) / self.total_rows

    def complete(self) -> None:
        self.finished_at = datetime.now(UTC)

    def as_dict(self) -> dict[str, object]:
        return {
            "source_file": self.source_file,
            "total_batches": self.total_batches,
            "total_rows": self.total_rows,
            "total_valid": self.total_valid,
            "total_invalid": self.total_invalid,
            "total_schema_rejected": self.total_schema_rejected,
            "total_skipped_batches": self.total_skipped_batches,
            "total_skipped_rows": self.total_skipped_rows,
            "reject_rate": round(self.reject_rate, 4),
            "started_at": self.started_at.isoformat(),
            "finished_at": self.finished_at.isoformat() if self.finished_at else None,
        }


@dataclass
class _BatchOutcome:
    """Per-batch counts, returned by _process_batch for checkpointing."""

    row_count: int
    valid_count: int
    invalid_count: int


class IngestionService:
    """
    Coordinates the full producer pipeline loop.

    Sequence per Parquet batch:
      0. Compute the deterministic batch_id from (source_file, seq) and
         skip the batch entirely if the checkpoint store shows it as
         completed by a previous run (shard replay convergence).
      1. Schema validate (Pydantic) -- reject completely malformed rows early
      2. Domain process (normalise + parse + enrich + validate + deduplicate)
      3. Publish valid trips to Kafka
      4. Dead-letter ALL invalid records of the batch in one send_batch
         call (schema rejects + domain rejects together)
      5. Optionally flush the producer, then record the batch checkpoint.

    The checkpoint is written only after the batch's effects are durable,
    so a crash mid-batch leaves the batch unmarked and the next run
    reprocesses it. Downstream idempotency (deterministic trip_ids,
    content-derived consumer batch_ids, ledger checks) makes that
    reprocessing converge instead of double-counting.

    Respects the ShutdownHandler flag -- finishes the current batch and
    then exits cleanly rather than stopping mid-batch.

    Usage:
        service = IngestionService(reader, domain_service, publisher,
                                   dead_letter_service, topic, shutdown_handler)
        summary = service.run()
    """

    def __init__(
        self,
        reader: ParquetReader,
        domain_service: TripDomainService,
        publisher: EventPublisher,
        dead_letter_service: DeadLetterService,
        topic: str,
        shutdown_handler: ShutdownHandler | None = None,
        validation_service: ValidationService | None = None,
        checkpoint_store: BatchCheckpointStore | None = None,
        batch_id_factory: Callable[[str, int], str] | None = None,
        flush_per_batch: bool = False,
    ) -> None:
        self._reader = reader
        self._domain_service = domain_service
        self._publisher = publisher
        self._dead_letter_service = dead_letter_service
        self._topic = topic
        self._shutdown_handler = shutdown_handler or ShutdownHandler()
        self._validation_service = validation_service or ValidationService()
        self._checkpoint_store = checkpoint_store or NullCheckpointStore()
        self._batch_id_factory = batch_id_factory or compute_batch_id
        self._flush_per_batch = flush_per_batch

    def run(self) -> IngestionSummary:
        """
        Iterate all Parquet batches and run the full ingestion pipeline.

        Returns IngestionSummary with counts for the completed run.
        Exits early (but cleanly) if shutdown is requested mid-file.
        """
        summary = IngestionSummary(source_file=self._reader.source_file)

        logger.info(
            "Ingestion started",
            extra={"source_file": self._reader.source_file, "topic": self._topic},
        )

        try:
            for batch_seq, raw_batch in enumerate(self._reader.iter_batches(), start=1):
                if self._shutdown_handler.is_shutdown_requested:
                    logger.info("Shutdown requested -- stopping after current batch")
                    break

                batch_id = self._batch_id_factory(self._reader.source_file, batch_seq)

                if self._checkpoint_store.is_completed(batch_id):
                    summary.total_skipped_batches += 1
                    summary.total_skipped_rows += len(raw_batch)
                    batches_skipped_total.labels(reason="checkpoint").inc()
                    logger.info(
                        "Batch already completed -- skipping (replay convergence)",
                        extra={
                            "batch_id": batch_id,
                            "batch_seq": batch_seq,
                            "rows": len(raw_batch),
                        },
                    )
                    continue

                with BatchCorrelationContext(batch_id):
                    outcome = self._process_batch(raw_batch, batch_id, summary)

                self._checkpoint_store.mark_completed(
                    BatchCheckpoint(
                        batch_id=batch_id,
                        batch_seq=batch_seq,
                        source_file=self._reader.source_file,
                        row_count=outcome.row_count,
                        valid_count=outcome.valid_count,
                        invalid_count=outcome.invalid_count,
                    )
                )

            summary.complete()

            logger.info("Ingestion complete", extra=summary.as_dict())
            return summary

        finally:
            self._publisher.flush()

    def _process_batch(
        self,
        raw_batch: list[dict[str, Any]],
        batch_id: str,
        summary: IngestionSummary,
    ) -> _BatchOutcome:
        summary.total_batches += 1
        summary.total_rows += len(raw_batch)

        # Step 1: application-level schema validation
        schema_valid, schema_invalid = self._validation_service.validate_batch(raw_batch)
        summary.total_schema_rejected += len(schema_invalid)
        if schema_invalid:
            trips_processed_total.labels(status="invalid").inc(len(schema_invalid))

        # Step 2: domain pipeline (normalise, enrich, validate, deduplicate)
        valid_trips, invalid_events = self._domain_service.process_batch(
            schema_valid, batch_id, self._reader.source_file
        )

        summary.total_valid += len(valid_trips)
        summary.total_invalid += len(invalid_events)
        if valid_trips:
            trips_processed_total.labels(status="valid").inc(len(valid_trips))
        if invalid_events:
            trips_processed_total.labels(status="invalid").inc(len(invalid_events))

        # Step 3: publish valid trips to Kafka
        if valid_trips:
            messages = [t.to_dict() for t in valid_trips]
            self._publisher.publish_batch(self._topic, messages)

        # Step 4: dead-letter ALL rejected records of this batch in one
        # call. Batching the DLQ write (one Kafka flush + one atomic disk
        # file per batch) keeps a 20%-bad batch from paying per-record
        # I/O, and the per-batch disk file makes DLQ replay idempotent.
        dl_records: list[DeadLetterRecord] = [
            DeadLetterRecord(
                original_record=row,
                error_message=error_msg,
                error_type="SchemaValidationError",
                stage=DeadLetterStage.VALIDATION,
                batch_id=batch_id,
                source_file=self._reader.source_file,
            )
            for row, error_msg in schema_invalid
        ]
        dl_records.extend(DeadLetterRecord.from_invalid_event(event) for event in invalid_events)
        if dl_records:
            self._dead_letter_service.send_batch(dl_records)

        # Step 5: optionally make the batch's Kafka effects durable before
        # the caller records the checkpoint. Without this, a crash after
        # checkpointing but before the final flush could lose buffered
        # messages of a batch already marked completed.
        if self._flush_per_batch:
            self._publisher.flush()

        logger.info(
            "Batch ingested",
            extra={
                "batch_id": batch_id,
                "raw": len(raw_batch),
                "schema_rejected": len(schema_invalid),
                "valid": len(valid_trips),
                "invalid": len(invalid_events),
            },
        )

        return _BatchOutcome(
            row_count=len(raw_batch),
            valid_count=len(valid_trips),
            invalid_count=len(schema_invalid) + len(invalid_events),
        )
