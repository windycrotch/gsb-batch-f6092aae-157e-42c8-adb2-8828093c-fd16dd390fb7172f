-- Applied-batch ledger for the consumer's exactly-once chain.
--
-- The consumer records each successfully persisted batch_id here AFTER
-- inserting the batch's rows into taxi.trips and BEFORE committing the
-- Kafka offset. On Kafka replay, a batch whose deterministic,
-- content-derived batch_id is already present is skipped -- the rows
-- are not re-inserted and metrics are not double-counted.
--
-- Engine: ReplacingMergeTree(applied_at)
--   Marking the same batch twice (e.g. ledger write retried) collapses
--   to a single row. Lookups use FINAL so a fresh mark is visible
--   before background merges run.

CREATE TABLE IF NOT EXISTS taxi.processed_batches
(
    batch_id    String,
    row_count   UInt32,
    source      LowCardinality(String),
    applied_at  DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(applied_at)
ORDER BY batch_id;
