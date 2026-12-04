from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

from .archive import MinioParquetSink
from .clickhouse_writer import COLUMNS, parse_timestamp
from .reconciler import build_parser


def recover_hour(
    archive: MinioParquetSink,
    client: Any,
    hour: datetime,
    *,
    apply: bool = False,
) -> int:
    end = hour + timedelta(hours=1)
    now = datetime.now(timezone.utc)
    if end > now or hour < now - timedelta(days=7):
        raise ValueError("Choose a closed UTC hour wholly within the 7-day ClickHouse raw TTL")

    prefix = hour.strftime("date=%Y-%m-%d/hour=%H/part-")
    count = 0
    seen: set[str] = set()
    for obj in archive.client.list_objects(archive.bucket, prefix=prefix, recursive=True):
        if not obj.object_name.endswith(".parquet"):
            continue
        rows = archive.read_part(obj.object_name, list(COLUMNS)).to_pylist()
        candidates = {}
        for row in rows:
            timestamp = parse_timestamp(row["event_time"])
            if not hour <= timestamp < end:
                raise ValueError(f"Wrong hour in {obj.object_name}: {timestamp}")
            event_id = row["event_id"]
            if event_id not in seen:
                candidates[event_id] = row
                seen.add(event_id)
        event_ids = list(candidates)
        for start in range(0, len(event_ids), 1000):
            ids = tuple(event_ids[start:start + 1000])
            existing = {
                row[0]
                for row in client.query(
                    "SELECT DISTINCT toString(event_id) FROM raw.market_events "
                    "WHERE event_time >= %(hour)s AND event_time < %(end)s AND event_id IN %(ids)s",
                    parameters={"hour": hour, "end": end, "ids": ids},
                ).result_rows
            }
            missing = [candidates[event_id] for event_id in ids if event_id not in existing]
            if missing and apply:
                insert_rows = [
                    tuple(parse_timestamp(row[col]) if col in ("event_time", "ingest_time") else row[col] for col in COLUMNS)
                    for row in missing
                ]
                client.insert("raw.market_events", insert_rows, column_names=list(COLUMNS))
            count += len(missing)
    return count


def run() -> None:
    import clickhouse_connect

    parser = build_parser()
    parser.description = "Restore missing ClickHouse raw rows from one archived UTC hour"
    parser.add_argument("--hour", required=True, help="UTC hour in YYYY-MM-DDTHH format")
    parser.add_argument("--apply", action="store_true", help="Insert missing rows into ClickHouse")
    args = parser.parse_args()
    try:
        hour = datetime.strptime(args.hour, "%Y-%m-%dT%H").replace(tzinfo=timezone.utc)
    except ValueError as error:
        parser.error(str(error))

    archive = MinioParquetSink(
        args.minio_endpoint, args.minio_access_key, args.minio_secret_key, args.minio_bucket,
        secure=args.minio_secure, create_bucket=False,
    )
    with clickhouse_connect.get_client(
        host=args.clickhouse_host, port=args.clickhouse_port,
        username=args.clickhouse_user, password=args.clickhouse_password,
    ) as client:
        count = recover_hour(archive, client, hour, apply=args.apply)
    print(f"{'Restored' if args.apply else 'Missing'}: {count}")


if __name__ == "__main__":
    run()
