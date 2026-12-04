from __future__ import annotations

import base64
import json
from datetime import datetime
from uuid import UUID

from aiokafka import AIOKafkaProducer, ConsumerRecord

from .models import NormalizedEvent

DLQ_TOPIC = "market.invalid-events"
FIELDS = (
    "event_id", "exchange", "market_type", "symbol", "event_type",
    "exchange_event_id", "event_time", "ingest_time",
)


def parse_event(value: bytes) -> NormalizedEvent:
    data = json.loads(value)
    if not isinstance(data, dict):
        raise ValueError("Expected a JSON object")
    event = NormalizedEvent(**data)
    for field in FIELDS:
        if not isinstance(getattr(event, field), str):
            raise ValueError(f"{field} must be a string")
    UUID(event.event_id)
    for timestamp in (event.event_time, event.ingest_time):
        if datetime.fromisoformat(timestamp).utcoffset() is None:
            raise ValueError("Timestamp must include a UTC offset")
    if event.event_type not in {"trade", "orderbook"} or not isinstance(event.payload, dict):
        raise ValueError("Invalid event type or payload")
    return event


class DeadLetterPublisher:
    def __init__(self, bootstrap_servers: str, group_id: str) -> None:
        self.group_id = group_id
        self.producer = AIOKafkaProducer(
            bootstrap_servers=bootstrap_servers,
            enable_idempotence=True,
            max_request_size=2 * 1024 * 1024,
        )

    async def publish(self, message: ConsumerRecord, error: Exception) -> None:
        key = f"{self.group_id}:{message.topic}:{message.partition}:{message.offset}"
        value = {
            "consumer_group": self.group_id,
            "topic": message.topic,
            "partition": message.partition,
            "offset": message.offset,
            "error": str(error)[:500],
            "value_base64": None if message.value is None else base64.b64encode(message.value).decode("ascii"),
        }
        await self.producer.send_and_wait(DLQ_TOPIC, json.dumps(value).encode(), key=key.encode())
