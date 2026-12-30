"""Tests d'intégration d'idempotence MongoDB et de routage réel en DLQ."""

from __future__ import annotations

import json
import time
import uuid
from datetime import UTC, datetime
from typing import Any

from confluent_kafka import KafkaError, TopicPartition

from src.common.kafka_utils import make_consumer, make_producer
from src.common.schemas import FraudAlertEvent, TriggeredRule
from src.config.settings import get_settings
from src.consumers.mongo_consumer import MongoAlertConsumer
from src.consumers.redis_consumer import RedisTransactionConsumer


def test_mongo_alert_upsert_is_idempotent_for_replayed_tx_id() -> None:
    settings = get_settings()
    consumer = MongoAlertConsumer(settings)
    tx_id = str(uuid.uuid4())
    alert = FraudAlertEvent(
        alert_id=f"TEST-ALT-{uuid.uuid4().hex[:10]}",
        tx_id=tx_id,
        customer_id=f"TEST_CUST_{uuid.uuid4().hex[:8]}",
        account_id=f"TEST_ACC_{uuid.uuid4().hex[:8]}",
        risk_score=55.0,
        severity="MEDIUM",
        triggered_rules=[
            TriggeredRule(rule_code="TEST_RULE", weight=55.0, description="Idempotence replay test")
        ],
        transaction_snapshot={
            "tx_id": tx_id,
            "amount": 12.5,
            "currency": "EUR",
            "channel": "CARD",
            "country": "FR",
            "tx_ts": datetime.now(UTC).isoformat(),
        },
        evidence={},
        scored_at_ms=int(time.time() * 1000),
        scored_at_iso=datetime.now(UTC).isoformat(),
    )

    try:
        assert consumer._upsert_alert(alert) is True
        assert consumer._upsert_alert(alert) is False
        result = consumer.router.execute_with_failover(
            lambda db: (
                db["fraud_alerts"].count_documents({"tx_id": tx_id}),
                db["analyst_audit_logs"].count_documents({"alert_id": alert.alert_id}),
            )
        )
        assert result == (1, 1)
    finally:
        consumer.router.execute_with_failover(
            lambda db: db["fraud_alerts"].delete_many({"tx_id": tx_id})
        )
        consumer.router.execute_with_failover(
            lambda db: db["analyst_audit_logs"].delete_many({"alert_id": alert.alert_id})
        )
        consumer.consumer.close()
        consumer.dlq_producer.flush(timeout=5.0)
        consumer.router.close()


def test_corrupt_redpanda_message_reaches_transactions_dlq() -> None:
    settings = get_settings()
    tag = uuid.uuid4().hex[:10].upper()
    marker = f"TEST_CORRUPT_{tag}"
    producer = make_producer(settings, client_id=f"test-dlq-{tag}")
    producer.produce(settings.topic_raw, key=marker.encode(), value=f'{{"tx_id":"{marker}", broken'.encode())
    assert producer.flush(timeout=10.0) == 0

    consumer = RedisTransactionConsumer(settings, group_id="redis-velocity-writer")
    snapshot = consumer.run(stop_after_idle_s=2.0)
    assert snapshot["dlq_sent"] >= 1

    reader = make_consumer(settings, group_id=f"test-dlq-reader-{tag}")
    found: list[dict[str, Any]] = []
    try:
        metadata = reader.list_topics(settings.topic_dlq, timeout=5.0)
        partitions = metadata.topics[settings.topic_dlq].partitions
        offsets = []
        for partition in partitions:
            topic_partition = TopicPartition(settings.topic_dlq, partition)
            low, high = reader.get_watermark_offsets(topic_partition, timeout=5.0)
            offsets.append(TopicPartition(settings.topic_dlq, partition, max(low, high - 100)))
        reader.assign(offsets)

        deadline = time.monotonic() + 30.0
        while time.monotonic() < deadline and not found:
            message = reader.poll(0.25)
            if message is None:
                continue
            if message.error():
                if message.error().code() != KafkaError._PARTITION_EOF:
                    raise RuntimeError(str(message.error()))
                continue
            envelope = json.loads(message.value().decode("utf-8"))
            if marker in envelope.get("raw_payload", ""):
                found.append(envelope)
        assert found
        assert found[0]["source_topic"] == settings.topic_raw
        assert found[0]["error_type"] == "JSONDecodeError"
    finally:
        reader.close()
