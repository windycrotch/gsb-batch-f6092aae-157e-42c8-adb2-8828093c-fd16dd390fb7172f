"""
Consumer entrypoint.

Reads accumulated trip batches from the Kafka topic, inserts them
into ClickHouse, and commits offsets only after a confirmed insert.

Exactly-once semantics:
  - Each accumulated batch gets a deterministic, content-derived batch_id.
  - Before inserting, the applied-batch ledger (taxi.processed_batches)
    is checked: an already-applied batch is skipped, not re-counted.
  - Kafka offset advances only after insert + ledger mark succeed.
  - If insert fails: no commit, same batch replayed on restart.
  - If the process dies after insert but before commit: the replayed
    batch is recognised by the ledger (or deduplicated by
    ReplacingMergeTree on trip_id in the residual crash window).

Graceful shutdown with drain deadline:
  - On SIGTERM/SIGINT the current batch is finished (persisted +
    committed) and the accumulator's final partial batch is drained.
  - KAFKA_DRAIN_TIMEOUT_SECONDS (default 10) bounds the drain. Batches
    not persisted within the budget are left UNCOMMITTED -- never
    half-committed -- and replay on the next start.

Startup sequence:
  1. lifecycle.startup("consumer") -- logging, tracing, ClickHouse, zones, Kafka consumer
  2. Wire ClickHouseTripRepository with initialised client
  3. Run consume loop until EOF or SIGTERM
  4. lifecycle.shutdown() -- commit final offsets, close connections

Run:
    python -m etl.entrypoints.consumer
"""

from __future__ import annotations

import logging
import sys

from etl.application.ingestion.persist_batch import BatchPersistHandler
from etl.config.settings import get_settings
from etl.domain.trip.repositories import TripRepository
from etl.infrastructure.clickhouse.batch_ledger import ClickHouseBatchLedger
from etl.infrastructure.kafka.consumer import KafkaConsumerAdapter
from etl.infrastructure.monitoring.kafka_lag import KafkaLagMonitor
from etl.runtime.consume_loop import run_consume_loop
from etl.runtime.lag_monitor_loop import LagMonitorLoop
from etl.runtime.lifecycle import AppComponents, shutdown, startup
from etl.runtime.shutdown import ShutdownHandler

logger = logging.getLogger(__name__)


def _build_trip_repository(components: AppComponents) -> TripRepository:
    """
    Wire ClickHouseTripRepository with the initialised ClickHouseClient.

    Import is deferred so this module is importable before
    infrastructure/clickhouse/ is generated.
    """
    from etl.infrastructure.clickhouse.repository import ClickHouseTripRepository

    if components.clickhouse_client is None:
        raise RuntimeError("startup() did not initialize ClickHouse client")

    return ClickHouseTripRepository(client=components.clickhouse_client)


def main() -> None:
    settings = get_settings()
    components: AppComponents | None = None
    lag_monitor_loop: LagMonitorLoop | None = None
    handler = ShutdownHandler()
    handler.register()

    try:
        components = startup(mode="consumer")

        if components.kafka_consumer is None:
            raise RuntimeError("startup() did not initialize Kafka consumer")
        consumer_adapter: KafkaConsumerAdapter = components.kafka_consumer

        if components.clickhouse_client is None:
            raise RuntimeError("startup() did not initialize ClickHouse client")

        trip_repository = _build_trip_repository(components)
        batch_ledger = ClickHouseBatchLedger(client=components.clickhouse_client)
        persist_handler = BatchPersistHandler(
            repository=trip_repository,
            ledger=batch_ledger,
        )

        # Kafka lag monitoring runs continuously in its own background
        # thread rather than being tied to the batch-processing loop below,
        # since lag should keep being reported even while the consumer is
        # blocked waiting on the next poll().
        lag_monitor = KafkaLagMonitor(
            bootstrap_servers=settings.kafka.bootstrap_servers,
            group_id=settings.kafka.consumer_group_id,
            topic=settings.kafka.topic,
        )
        lag_monitor_loop = LagMonitorLoop(lag_monitor)
        lag_monitor_loop.start()

        # Register consumer close as a shutdown callback so that
        # if SIGTERM fires mid-poll, the consumer exits the
        # consume_batches() loop cleanly via the shutdown flag.
        handler.register_callback(lambda: logger.info("Shutdown flag set, finishing current batch"))

        stats = run_consume_loop(
            batches=consumer_adapter.consume_batches(handler),
            persist=persist_handler.handle,
            commit=consumer_adapter.commit,
            shutdown_handler=handler,
            drain_timeout_seconds=settings.kafka.drain_timeout_seconds,
        )

        logger.info(
            "Consumer finished",
            extra={
                "batches_applied": stats.batches_applied,
                "batches_skipped": stats.batches_skipped,
                "batches_failed": stats.batches_failed,
                "batches_abandoned": stats.batches_abandoned,
                "rows_persisted": stats.rows_persisted,
            },
        )

    except KeyboardInterrupt:
        logger.info("Consumer interrupted by user")

    except Exception as exc:
        logger.critical(
            "Consumer failed with unhandled exception: %s",
            exc,
            exc_info=True,
        )
        sys.exit(1)

    finally:
        # consumer_adapter is components.kafka_consumer -- shutdown(components)
        # closes it below, so it is not closed separately here.
        if lag_monitor_loop is not None:
            lag_monitor_loop.shutdown()
        if components is not None:
            shutdown(components)


if __name__ == "__main__":
    main()
