from airflow import DAG
from airflow.operators.bash import BashOperator
from pendulum import datetime


with DAG(
    dag_id="crypto_market_hourly",
    start_date=datetime(2026, 1, 1, tz="UTC"),
    schedule="*/5 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2},
    tags=["crypto-market", "dbt", "recovery"],
) as dag:
    retry_partial_gaps = BashOperator(
        task_id="retry_partial_gaps",
        bash_command=(
            "market-gap-retry "
            "--bootstrap-servers ${KAFKA_BOOTSTRAP_SERVERS:-localhost:9092} "
            "--clickhouse-host ${CLICKHOUSE_HOST:-localhost} "
            "--clickhouse-port ${CLICKHOUSE_PORT:-8123} "
            "--clickhouse-user ${CLICKHOUSE_USER:-pipeline} "
            "--clickhouse-password ${CLICKHOUSE_PASSWORD:?set CLICKHOUSE_PASSWORD}"
        ),
    )

    reconcile = BashOperator(
        task_id="market_reconcile",
        bash_command=(
            "market-reconcile "
            "--minio-endpoint ${MINIO_ENDPOINT:-localhost:9000} "
            "--minio-access-key ${MINIO_ROOT_USER:?set MINIO_ROOT_USER} "
            "--minio-secret-key ${MINIO_ROOT_PASSWORD:?set MINIO_ROOT_PASSWORD} "
            "--minio-bucket ${MINIO_BUCKET:-market-raw} "
            "--clickhouse-host ${CLICKHOUSE_HOST:-localhost} "
            "--clickhouse-port ${CLICKHOUSE_PORT:-8123} "
            "--clickhouse-user ${CLICKHOUSE_USER:-pipeline} "
            "--clickhouse-password ${CLICKHOUSE_PASSWORD:?set CLICKHOUSE_PASSWORD}"
        ),
    )

    prepare_dbt_watermark = BashOperator(
        task_id="prepare_dbt_watermark",
        bash_command=(
            "python -c \"import os, clickhouse_connect; "
            "c=clickhouse_connect.get_client(host=os.environ.get('CLICKHOUSE_HOST','localhost'), "
            "port=int(os.environ.get('CLICKHOUSE_PORT','8123')), username=os.environ.get('CLICKHOUSE_USER','pipeline'), "
            "password=os.environ['CLICKHOUSE_PASSWORD']); "
            "c.command('CREATE TABLE IF NOT EXISTS ops.dbt_watermarks (watermark DateTime64(3, \\\'UTC\\\'), recorded_at DateTime64(3, \\\'UTC\\\')) ENGINE = MergeTree ORDER BY recorded_at'); "
            "c.command('INSERT INTO ops.dbt_watermarks SELECT max(ingest_time), now64(3) FROM raw.market_events')\""
        ),
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command="cd ${PROJECT_DIR:-.}/analytics && dbt run --profiles-dir ${DBT_PROFILES_DIR:-$HOME/.dbt}",
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command="cd ${PROJECT_DIR:-.}/analytics && dbt test --profiles-dir ${DBT_PROFILES_DIR:-$HOME/.dbt}",
    )

    retry_partial_gaps >> reconcile >> prepare_dbt_watermark >> dbt_run >> dbt_test
