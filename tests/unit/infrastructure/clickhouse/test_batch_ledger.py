from __future__ import annotations

from unittest.mock import MagicMock

from etl.infrastructure.clickhouse.batch_ledger import (
    ClickHouseBatchLedger,
    InMemoryBatchLedger,
)


# InMemoryBatchLedger
def test_in_memory_ledger_marks_and_checks():
    ledger = InMemoryBatchLedger()
    assert ledger.is_applied("b1") is False
    ledger.mark_applied("b1", row_count=10, source="kafka")
    assert ledger.is_applied("b1") is True
    assert ledger.is_applied("b2") is False


def test_in_memory_ledger_mark_is_idempotent():
    ledger = InMemoryBatchLedger()
    ledger.mark_applied("b1", row_count=10, source="kafka")
    ledger.mark_applied("b1", row_count=10, source="kafka")
    assert len(ledger) == 1


# ClickHouseBatchLedger SQL shape
def test_clickhouse_ledger_is_applied_queries_final():
    client = MagicMock()
    client.execute.return_value = [(1,)]
    ledger = ClickHouseBatchLedger(client=client)

    assert ledger.is_applied("b1") is True

    query, params = client.execute.call_args[0]
    assert "FROM taxi.processed_batches FINAL" in query
    assert params == {"batch_id": "b1"}


def test_clickhouse_ledger_is_applied_false_when_absent():
    client = MagicMock()
    client.execute.return_value = [(0,)]
    ledger = ClickHouseBatchLedger(client=client)
    assert ledger.is_applied("missing") is False


def test_clickhouse_ledger_mark_inserts_row():
    client = MagicMock()
    ledger = ClickHouseBatchLedger(client=client)

    ledger.mark_applied("b1", row_count=42, source="kafka")

    query, rows = client.execute_many.call_args[0]
    assert "INSERT INTO taxi.processed_batches" in query
    assert rows == [("b1", 42, "kafka")]
