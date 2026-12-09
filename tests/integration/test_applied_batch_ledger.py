"""
Integration: applied-batch ledger against real ClickHouse.

Verifies the consumer-side exactly-once chain end to end:
  - BatchPersistHandler inserts a batch and marks the ledger
  - re-delivering the same batch (same content-derived batch_id, as a
    Kafka replay would produce) is skipped -- taxi.trips FINAL count
    does not grow and the insert is not re-attempted
  - the ledger row itself is visible in taxi.processed_batches

Requires running ClickHouse (make up). Skips if unavailable.
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime

import pytest

from tests.integration.conftest import requires_clickhouse

pytestmark = [requires_clickhouse, pytest.mark.integration]


def _trip_dict(n: int, batch_id: str) -> dict:
    pickup = datetime(2024, 1, 15, 10, n % 12, 0, tzinfo=UTC)
    dropoff = datetime(2024, 1, 15, 10, n % 12, 30, tzinfo=UTC)
    return {
        "trip_id": f"ledger-it-{batch_id[:8]}-{n}",
        "vendor_id": "CMT",
        "pickup_datetime": pickup,
        "dropoff_datetime": dropoff,
        "trip_duration_seconds": 1800,
        "passenger_count": 1,
        "trip_distance": 3.0,
        "pickup_location_id": 161,
        "dropoff_location_id": 236,
        "pickup_zone": "Midtown Center",
        "dropoff_zone": "Upper East Side North",
        "pickup_borough": "Manhattan",
        "dropoff_borough": "Manhattan",
        "fare_amount": 12.5,
        "extra": 1.0,
        "mta_tax": 0.5,
        "tip_amount": 3.0,
        "tolls_amount": 0.0,
        "improvement_surcharge": 0.3,
        "congestion_surcharge": 2.5,
        "airport_fee": 0.0,
        "total_amount": 19.8,
        "payment_type": "Credit card",
        "rate_code": "Standard",
        "store_and_fwd_flag": "No",
        "ingested_at": datetime(2024, 1, 15, 12, 0, 0, tzinfo=UTC),
        "batch_id": batch_id,
        "source_file": "ledger_integration_test",
    }


def test_replayed_batch_is_not_double_counted(ch_client, apply_clickhouse_schema):
    from etl.application.ingestion.persist_batch import (
        BatchPersistHandler,
        PersistOutcome,
    )
    from etl.infrastructure.clickhouse.batch_ledger import ClickHouseBatchLedger
    from etl.infrastructure.clickhouse.repository import ClickHouseTripRepository
    from etl.runtime.batching import AccumulatedBatch

    batch_id = uuid.uuid5(uuid.NAMESPACE_URL, f"ledger-it-{uuid.uuid4()}").hex
    rows = [_trip_dict(i, batch_id) for i in range(5)]
    batch = AccumulatedBatch(rows=rows, batch_id=batch_id, source="kafka")

    handler = BatchPersistHandler(
        repository=ClickHouseTripRepository(client=ch_client),
        ledger=ClickHouseBatchLedger(client=ch_client),
    )

    try:
        assert handler.handle(batch) == PersistOutcome.APPLIED
        # Kafka replay of the same batch: must be skipped.
        assert handler.handle(batch) == PersistOutcome.SKIPPED_ALREADY_APPLIED
        assert handler.handle(batch) == PersistOutcome.SKIPPED_ALREADY_APPLIED

        count = ch_client.execute(
            "SELECT count() FROM taxi.trips FINAL WHERE batch_id = %(b)s",
            {"b": batch_id},
        )[0][0]
        assert int(count) == 5

        ledger_rows = ch_client.execute(
            "SELECT count() FROM taxi.processed_batches FINAL WHERE batch_id = %(b)s",
            {"b": batch_id},
        )[0][0]
        assert int(ledger_rows) == 1
    finally:
        ch_client.execute("ALTER TABLE taxi.trips DELETE WHERE batch_id = %(b)s", {"b": batch_id})
        ch_client.execute(
            "ALTER TABLE taxi.processed_batches DELETE WHERE batch_id = %(b)s",
            {"b": batch_id},
        )
