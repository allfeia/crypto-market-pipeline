from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

from crypto_market_pipeline.archive import event_to_row
from crypto_market_pipeline.models import NormalizedEvent
from crypto_market_pipeline.raw_recovery import recover_hour
import pyarrow as pa


def test_recovery_inserts_only_missing_ids_and_can_be_repeated() -> None:
    hour = (datetime.now(timezone.utc) - timedelta(hours=2)).replace(minute=0, second=0, microsecond=0)
    rows = [
        event_to_row(NormalizedEvent.create(
            exchange="bybit", market_type="spot", symbol="BTCUSDT", event_type="trade",
            exchange_event_id=str(i), event_time=hour, payload={},
        ))
        for i in range(2)
    ]
    restored = {rows[0]["event_id"]}

    class ClickHouse:
        def query(self, sql, parameters):
            return SimpleNamespace(result_rows=[(value,) for value in parameters["ids"] if value in restored])

        def insert(self, table, values, column_names):
            restored.update(row[0] for row in values)

    archive = SimpleNamespace(
        client=SimpleNamespace(list_objects=lambda *args, **kwargs: [
            SimpleNamespace(object_name="part-a.parquet"), SimpleNamespace(object_name="part-b.parquet"),
        ]),
        bucket="market-raw",
        read_part=lambda *args: pa.Table.from_pylist(rows),
    )
    client = ClickHouse()
    assert recover_hour(archive, client, hour) == 1
    assert len(restored) == 1
    assert recover_hour(archive, client, hour, apply=True) == 1
    assert recover_hour(archive, client, hour, apply=True) == 0
