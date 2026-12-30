"""Fabriques Redpanda (API Kafka) et publication vers la Dead-Letter Queue (DLQ)."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient

from src.config.settings import Settings


def make_producer(settings: Settings, client_id: str = "fraud-producer") -> Producer:
    return Producer(
        {
            "bootstrap.servers": settings.redpanda_bootstrap,
            "client.id": client_id,
            "acks": "all",
            "enable.idempotence": True,
            "linger.ms": 5,
            "batch.num.messages": 1000,
            "compression.type": "lz4",
        }
    )


def make_consumer(
    settings: Settings,
    group_id: str,
    auto_offset_reset: str = "earliest",
) -> Consumer:
    return Consumer(
        {
            "bootstrap.servers": settings.redpanda_bootstrap,
            "group.id": group_id,
            "auto.offset.reset": auto_offset_reset,
            "enable.auto.commit": False,
            "fetch.wait.max.ms": 50,
            "session.timeout.ms": 15000,
            "max.poll.interval.ms": 300000,
        }
    )


def make_admin(settings: Settings) -> AdminClient:
    return AdminClient({"bootstrap.servers": settings.redpanda_bootstrap})


def publish_dlq(
    producer: Producer,
    dlq_topic: str,
    source_topic: str,
    consumer_group: str,
    raw_payload: bytes | str | None,
    error_type: str,
    error_message: str,
    retries: int,
    partition: int | None = None,
    offset: int | None = None,
) -> None:
    """Envoie un message corrompu ou en échec définitif dans `transactions.dlq`."""
    if isinstance(raw_payload, bytes):
        raw_str = raw_payload.decode("utf-8", errors="replace")
    elif raw_payload is None:
        raw_str = ""
    else:
        raw_str = raw_payload

    envelope: dict[str, Any] = {
        "failed_at": datetime.now(UTC).isoformat(),
        "source_topic": source_topic,
        "consumer_group": consumer_group,
        "source_partition": partition,
        "source_offset": offset,
        "error_type": error_type,
        "error_message": str(error_message)[:1000],
        "retries_attempted": retries,
        "raw_payload": raw_str[:4096],
    }
    producer.produce(
        dlq_topic,
        key=f"{consumer_group}:{partition}:{offset}".encode(),
        value=json.dumps(envelope, ensure_ascii=False).encode("utf-8"),
    )
    producer.flush(timeout=5.0)
