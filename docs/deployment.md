# Deployment diagram

```mermaid
flowchart TB
    subgraph EXCHANGES[Внешние источники]
        BYBIT[Bybit WebSocket]
        OKX[OKX WebSocket]
        BYBIT_REST[Bybit REST API]
        BYBIT_ARCHIVE[Bybit public archive<br/>daily CSV.gz]
        OKX_REST[OKX REST API]
    end

    subgraph COLLECTORS[Collector-сервисы]
        B_COL[bybit-collector<br/>trades task<br/>orderbook task]
        O_COL[okx-collector<br/>trades task<br/>orderbook task]
        BACKFILL[trade REST backfill<br/>inside collector]
    end

    subgraph STREAM[Поток событий]
        K[Kafka<br/>market.trades<br/>market.orderbook]
        G1[consumer group<br/>market-raw-minio]
        G2[consumer group<br/>market-raw-clickhouse]
    end

    subgraph RAW[Raw storage]
        A[market-raw-minio<br/>Kafka consumer]
        M[MinIO S3<br/>raw Parquet]
        CW[market-raw-clickhouse<br/>Kafka consumer]
        CR[ClickHouse raw<br/>raw.events]
        R[market-reconcile<br/>manifest checker]
        OPS[ClickHouse ops<br/>raw_reconciliation<br/>trade_gap_coverage]
    end

    subgraph ANALYTICS[Analytics layer]
        D[dbt-clickhouse]
        C[ClickHouse analytics<br/>candles, spread, arbitrage]
    end

    subgraph ORCHESTRATION[Оркестрация и уведомления]
        AIR[Airflow]
        TG[Telegram]
    end

    BYBIT -->|WebSocket JSON| B_COL
    OKX -->|WebSocket JSON| O_COL
    BYBIT_REST -->|Пропущенные сделки| BACKFILL
    BYBIT_ARCHIVE -->|Полный архив завершённых UTC-дней| BACKFILL
    OKX_REST -->|Пропущенные сделки| BACKFILL

    B_COL -->|Нормализованные события| K
    O_COL -->|Нормализованные события| K
    BACKFILL -->|События с тем же контрактом| K

    K -->|Полный поток| G1
    G1 --> A
    A -->|Raw Parquet<br/>commit после записи| M

    K -->|Полный поток независимо| G2
    G2 --> CW
    CW -->|Raw events<br/>commit после вставки| CR
    M -->|JSON manifests| R
    CR -->|Logical rows by event_id| R
    R -->|Reconciliation result| OPS

    CR -->|Raw relations| D
    D -->|Analytics models| C
    AIR -->|Запускает dbt и тесты| D
    C -->|Порог спреда| AIR
    AIR -->|Alert| TG
    AIR -->|Запрашивает gap recovery| BACKFILL
```

## Сроки хранения raw-данных

Для локального стенда Kafka хранит сегменты `market.trades` и `market.orderbook`
до 24 часов или до 512 МиБ на partition. При трёх partitions на topic это
ориентир в 3 ГиБ для двух topics. Фактический размер может быть выше, поскольку
Kafka удаляет целые закрытые сегменты. При высокой нагрузке лимит размера может
сократить окно повторного чтения.

MinIO хранит почасовые Parquet и соседние манифесты 14 дней с момента записи
объекта. Правило охватывает ключи с префиксом `date=`. Старые ключи с другим
префиксом требуют отдельной проверки миграции. TTL ClickHouse raw составляет 7 дней.

Значения можно изменить в `.env` через `KAFKA_RETENTION_MS`,
`KAFKA_RETENTION_BYTES` и `MINIO_RAW_RETENTION_DAYS`.
На запущенном стенде политики применяются явно:

```bash
docker compose run --rm -e APPLY_KAFKA_RETENTION=1 kafka-init
docker compose --profile maintenance run --rm --build minio-retention
```

Команды обновляют настройки существующих topics и bucket. После применения
Kafka и MinIO могут автоматически удалить уже накопленные данные за пределами
новых лимитов.

## Диагностика и восстановление raw-слоя

Некорректные Kafka-сообщения оба raw consumer отправляют в
`market.invalid-events`. Запись содержит consumer group, исходные topic,
partition и offset, ошибку и исходный payload в Base64. Offset исходного
сообщения подтверждается после записи в DLQ. Один сбойный record может
появиться в DLQ для обеих групп. Ключ включает группу и координаты записи.

MinIO archiver перед записью проверяет `event_id` по Parquet того же UTC-часа.
При перезапуске он заново читает архив и восстанавливает отсутствующие
манифесты. Этот режим рассчитан на один экземпляр archiver на bucket.
Повторы в ранее созданных файлах остаются в архиве.

Чтобы проверить восстановление ClickHouse из MinIO, выберите закрытый
UTC-час, который полностью входит в семидневный TTL ClickHouse raw:

```bash
market-raw-recover \
  --hour YYYY-MM-DDTHH \
  --minio-access-key "$MINIO_ROOT_USER" \
  --minio-secret-key "$MINIO_ROOT_PASSWORD" \
  --clickhouse-user "${CLICKHOUSE_USER:-pipeline}" \
  --clickhouse-password "$CLICKHOUSE_PASSWORD"
```

Команде `market-raw-recover` передаются `--hour YYYY-MM-DDTHH` и параметры
доступа к MinIO и ClickHouse, как у `market-reconcile`. По умолчанию она
только считает отсутствующие записи. С `--apply` она вставляет только
отсутствующие `event_id`. Перед вставкой проверьте, что ClickHouse consumer догнал Kafka. Повторная сверка покажет состояние после записи.
Запуск восстановления выполняется оператором для выбранного часа.
