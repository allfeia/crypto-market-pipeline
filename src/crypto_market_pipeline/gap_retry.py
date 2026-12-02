from __future__ import annotations

import argparse
import asyncio
import logging
from datetime import datetime, timezone

from .backfill import recover_trade_gap
from .gap_ledger import ClickHouseGapLedger
from .sinks import KafkaSink

logger = logging.getLogger(__name__)


def _parse_datetime(value: datetime) -> datetime:
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


async def retry_partial_gaps(args: argparse.Namespace) -> None:
    import clickhouse_connect

    client = await asyncio.to_thread(
        clickhouse_connect.get_client,
        host=args.clickhouse_host,
        port=args.clickhouse_port,
        username=args.clickhouse_user,
        password=args.clickhouse_password,
        database="ops",
    )
    def load_rows() -> list[tuple[object, ...]]:
        return client.query(
            """
            SELECT exchange, symbol, requested_start, requested_end
            FROM
            (
                SELECT
                    exchange,
                    symbol,
                    requested_start,
                    requested_end,
                    argMax(status, checked_at) AS status
                FROM ops.trade_gap_coverage
                GROUP BY exchange, symbol, requested_start, requested_end, gap_id
            )
            WHERE status = 'PARTIAL'
            ORDER BY requested_start
            """
        ).result_rows

    rows = await asyncio.to_thread(load_rows)
    sink = KafkaSink(args.bootstrap_servers, "airflow-gap-retry")
    ledger = ClickHouseGapLedger(args.clickhouse_host, args.clickhouse_port, args.clickhouse_user, args.clickhouse_password)
    await sink.start()
    await ledger.start()
    try:
        for exchange, symbol, start, end in rows:
            logger.info("Retrying PARTIAL gap for %s %s", exchange, symbol)
            await recover_trade_gap(
                exchange,
                symbol,
                _parse_datetime(start),
                _parse_datetime(end),
                sink.write,
                ledger.record,
            )
    finally:
        await ledger.close()
        await sink.close()
        await asyncio.to_thread(client.close)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Retry partial trade gaps")
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--clickhouse-host", default="localhost")
    parser.add_argument("--clickhouse-port", type=int, default=8123)
    parser.add_argument("--clickhouse-user", default="")
    parser.add_argument("--clickhouse-password", default="")
    return parser


def run() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    asyncio.run(retry_partial_gaps(build_parser().parse_args()))
