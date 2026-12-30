"""Socle commun pour les consumers Redpanda (validation, retry, DLQ, commit manuel)."""

from __future__ import annotations

import json
import signal
import threading
import time
from abc import ABC, abstractmethod
from typing import Any

from confluent_kafka import KafkaError, Message
from pydantic import ValidationError

from src.common.kafka_utils import make_consumer, make_producer, publish_dlq
from src.common.logging_utils import get_logger
from src.common.metrics import ComponentMetrics
from src.common.retry import retry_with_backoff
from src.common.schemas import TransactionEvent
from src.config.settings import Settings


class BaseTransactionConsumer(ABC):
    """Consumer Redpanda résilient avec arrêt gracieux, retries et routage DLQ."""

    def __init__(
        self,
        settings: Settings,
        group_id: str,
        topic: str | None = None,
        batch_size: int = 1,
        flush_interval_s: float = 0.2,
    ) -> None:
        self.settings = settings
        self.group_id = group_id
        self.topic = topic or settings.topic_raw
        self.batch_size = max(1, batch_size)
        self.flush_interval_s = flush_interval_s
        self.logger = get_logger(f"consumer.{group_id}", level=settings.log_level)
        self.metrics = ComponentMetrics(name=group_id)
        self._stop_event = threading.Event()
        self.consumer = make_consumer(settings, group_id=group_id)
        self.dlq_producer = make_producer(settings, client_id=f"{group_id}-dlq")

    def request_stop(self) -> None:
        self._stop_event.set()

    def _install_signal_handlers(self) -> None:
        if threading.current_thread() is not threading.main_thread():
            return

        def _handle(_signum: int, _frame: Any) -> None:
            self.logger.info("Arrêt gracieux demandé")
            self._stop_event.set()

        signal.signal(signal.SIGINT, _handle)
        signal.signal(signal.SIGTERM, _handle)

    def parse_event(self, raw: bytes) -> TransactionEvent:
        data = json.loads(raw.decode("utf-8"))
        return TransactionEvent.model_validate(data)

    @abstractmethod
    def process_batch(self, events: list[TransactionEvent]) -> list[tuple[float, float | None, bool]]:
        """Traite un lot d'événements et retourne `[(latency_ms, lag_ms, is_dup), ...]`."""

    def _handle_dlq(self, msg: Message, error_type: str, err: Exception, retries: int) -> None:
        publish_dlq(
            producer=self.dlq_producer,
            dlq_topic=self.settings.topic_dlq,
            source_topic=msg.topic() or self.topic,
            consumer_group=self.group_id,
            raw_payload=msg.value(),
            error_type=error_type,
            error_message=str(err),
            retries=retries,
            partition=msg.partition(),
            offset=msg.offset(),
        )
        self.metrics.record_dlq()
        self.logger.warning(
            "Message routé vers DLQ",
            extra={
                "extra_fields": {
                    "error_type": error_type,
                    "partition": msg.partition(),
                    "offset": msg.offset(),
                    "retries": retries,
                }
            },
        )

    def _flush_buffer(self, buffer: list[tuple[Message, TransactionEvent]]) -> None:
        if not buffer:
            return
        events = [ev for _, ev in buffer]
        t0 = time.perf_counter()
        try:
            results = retry_with_backoff(
                lambda: self.process_batch(events),
                max_retries=self.settings.max_retries,
                base_backoff_ms=self.settings.retry_backoff_ms,
            )
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            avg_lat = elapsed_ms / len(events)
            for idx, (lat_ms, lag_ms, is_dup) in enumerate(results):
                if is_dup:
                    self.metrics.record_duplicate()
                else:
                    self.metrics.record_ok(lat_ms if lat_ms > 0 else avg_lat, lag_ms)
                _ = idx
        except Exception:
            # Si le lot échoue après retries, isoler message par message vers retry/DLQ
            for msg, ev in buffer:
                try:
                    res = retry_with_backoff(
                        lambda e=ev: self.process_batch([e]),
                        max_retries=self.settings.max_retries,
                        base_backoff_ms=self.settings.retry_backoff_ms,
                    )
                    lat_ms, lag_ms, is_dup = res[0]
                    if is_dup:
                        self.metrics.record_duplicate()
                    else:
                        self.metrics.record_ok(lat_ms, lag_ms)
                except Exception as exc:
                    self.metrics.record_error()
                    self._handle_dlq(msg, type(exc).__name__, exc, self.settings.max_retries)

        last_msg = buffer[-1][0]
        self.consumer.commit(message=last_msg, asynchronous=False)
        buffer.clear()

    def run(self, stop_after_idle_s: float | None = None, max_messages: int | None = None) -> dict[str, Any]:
        """Boucle de consommation principale. Commit manuel après traitement ou DLQ."""
        self._install_signal_handlers()
        self.consumer.subscribe([self.topic])
        self.logger.info(
            "Consumer démarré",
            extra={"extra_fields": {"topic": self.topic, "batch_size": self.batch_size}},
        )
        buffer: list[tuple[Message, TransactionEvent]] = []
        last_flush = time.monotonic()
        last_msg_ts = time.monotonic()
        seen = 0

        try:
            while not self._stop_event.is_set():
                if max_messages is not None and seen >= max_messages:
                    break
                msg = self.consumer.poll(timeout=0.2)
                now = time.monotonic()

                if msg is None:
                    if buffer and (now - last_flush) >= self.flush_interval_s:
                        self._flush_buffer(buffer)
                        last_flush = now
                    if (
                        stop_after_idle_s is not None
                        and not buffer
                        and (now - last_msg_ts) >= stop_after_idle_s
                    ):
                        break
                    continue

                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    self.logger.error("Erreur Kafka", extra={"extra_fields": {"err": str(msg.error())}})
                    continue

                last_msg_ts = now
                raw = msg.value()
                try:
                    ev = self.parse_event(raw)
                except (UnicodeDecodeError, json.JSONDecodeError, ValidationError) as exc:
                    # Erreur de format non récupérable : pas de retry inutile → DLQ immédiate
                    self._flush_buffer(buffer)
                    self.metrics.record_error()
                    self._handle_dlq(msg, type(exc).__name__, exc, retries=0)
                    self.consumer.commit(message=msg, asynchronous=False)
                    seen += 1
                    continue

                buffer.append((msg, ev))
                seen += 1
                if len(buffer) >= self.batch_size or (now - last_flush) >= self.flush_interval_s:
                    self._flush_buffer(buffer)
                    last_flush = now

            self._flush_buffer(buffer)
        finally:
            self.consumer.close()
            self.dlq_producer.flush(timeout=5.0)
            self.close()
            snap = self.metrics.snapshot()
            self.logger.info("Consumer arrêté", extra={"extra_fields": snap})
        return snap

    def close(self) -> None:  # noqa: B027
        """Libération des connexions DB (à surcharger)."""
