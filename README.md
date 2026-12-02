# Crypto Market Pipeline

Потоковый ETL/ELT-пайплайн рыночных данных Bybit и OKX. Проект собирает публичные сделки и обновления стакана, нормализует форматы бирж, передаёт события через Kafka и архивирует их в почасовые Parquet-партиции.

## Архитектура

```text
Bybit / OKX WebSocket
        ↓
Python collectors
        ↓
Kafka
       ↙   ↘
MinIO raw  ClickHouse raw
                ↓
           dbt-clickhouse
                ↓
       ClickHouse analytics marts
```

Sequence-диаграмма находится в [docs/sequence-diagram.md](docs/sequence-diagram.md), deployment diagram — в [docs/deployment.md](docs/deployment.md).

## Реализовано

- Асинхронные WebSocket-клиенты Bybit и OKX для spot BTC/USDT.
- Сбор trades и order book updates.
- Переподключение с exponential backoff.
- Нормализация сообщений в единую схему.
- Детерминированный UUID5 `event_id` для идентификации и дедупликации в текущем буфере archiver.
- JSONL sink для локальной проверки.
- Kafka sink с topics `market.trades` и `market.orderbook`.
- Kafka consumer для записи событий в Parquet. Partition path включает только UTC date и hour. Поля exchange, event_type и symbol хранятся внутри Parquet.
- Две независимые Kafka consumer groups для MinIO и ClickHouse raw.
- Kafka, MinIO, ClickHouse и два collector-контейнера в Docker Compose.
- ClickHouse raw writer и dbt-модели свечей и межбиржевого spread.
- Manifest-файлы MinIO и CLI `market-reconcile` для сверки MinIO raw с ClickHouse raw.
- Trade REST-backfill после reconnect WebSocket с публикацией в `market.trades` и журналом покрытия в `ops.trade_gap_coverage`.
- OKX backfill использует pagination `history-trades`. Bybit использует recent-trade для немедленного fallback и официальный daily archive для полного восстановления завершённых UTC-дней.
- Gap не помечается восстановленным без доказанного покрытия. Возможны статусы `RECOVERED`, `PARTIAL` и `UNRECOVERED`.

## Установка

```bash
.venv/bin/python -m pip install .
.venv/bin/python -m pip install '.[dev]'
```

## Сбор событий в Kafka

Запустить два независимых процесса, по одному на биржу:

```bash
.venv/bin/bybit-collector \
  --sink kafka \
  --symbol BTCUSDT \
  --kafka-bootstrap-servers localhost:9092
```

```bash
.venv/bin/okx-collector \
  --sink kafka \
  --symbol BTCUSDT \
  --kafka-bootstrap-servers localhost:9092
```

## Архивация Kafka-событий

Запись raw-событий в MinIO:

```bash
.venv/bin/market-archiver \
  --minio-endpoint localhost:9000 \
  --minio-access-key "$MINIO_ROOT_USER" \
  --minio-secret-key "$MINIO_ROOT_PASSWORD" \
  --minio-bucket market-raw \
  --bootstrap-servers localhost:9092 \
  --flush-interval-seconds 60 \
  --flush-rows 10000
```

Пример partition path:

```text
date=2026-11-22/hour=14/part-<batch-hash>.parquet
```

## Локальная инфраструктура

```bash
docker compose up -d --build kafka minio market-archiver bybit-collector okx-collector
```

Kafka доступен на `localhost:9092`. Внутри Compose collectors подключаются к Kafka по адресу `kafka:29092`. MinIO API доступен на `http://localhost:9000`, web-консоль — на `http://localhost:9001`.

Для локального Compose используется pinned community-образ `alpine/minio`, потому что официальные Community-образы MinIO недоступны из используемых registry.

Логи collectors:

```bash
docker compose logs -f bybit-collector okx-collector
```

## ClickHouse и dbt

ClickHouse хранит две группы таблиц. `raw.market_events` получает полный поток через отдельную Kafka consumer group, а dbt читает raw-слой и записывает свечи и межбиржевой spread в analytics-таблицы.

Запустить ClickHouse и raw writer вместе с Kafka:

```bash
docker compose up -d --build kafka minio clickhouse bybit-collector okx-collector clickhouse-raw-writer
```

Для запуска dbt необходимо установить зависимости из `analytics/requirements.txt`, скопируйте `analytics/profiles.yml.example` в `~/.dbt/profiles.yml`, затем выполните:

```bash
cd analytics
dbt run
dbt test
```

Raw ClickHouse хранится 7 дней. MinIO остаётся долговременным raw-архивом.

## Airflow

Airflow запускается в Compose через CeleryExecutor и выполняет DAG `crypto_market_hourly` каждые 5 минут.

```bash
docker compose up -d airflow-postgres airflow-redis
docker compose up airflow-init
docker compose up -d airflow-webserver airflow-scheduler airflow-worker
```

Airflow UI доступен на `http://localhost:8080`. Worker содержит команды `market-gap-retry`, `market-reconcile` и `dbt`.

Проверить согласованность новых raw-объектов:

```bash
.venv/bin/market-reconcile \
  --minio-endpoint localhost:9000 \
  --minio-access-key "$MINIO_ROOT_USER" \
  --minio-secret-key "$MINIO_ROOT_PASSWORD" \
  --minio-bucket market-raw \
  --clickhouse-host localhost \
  --clickhouse-port 8123 \
  --clickhouse-user pipeline \
  --clickhouse-password "$CLICKHOUSE_PASSWORD"
```

## Тесты

```bash
.venv/bin/pytest -q
```

Тесты проверяют UUID5, нормализацию Bybit и OKX, почасовую partition-схему и формирование Parquet batch-а.
