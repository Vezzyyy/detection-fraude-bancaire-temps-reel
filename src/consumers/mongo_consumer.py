"""Consumer MongoDB — Dossiers d'alertes (`fraud_alerts`) et journal d'audit (`analyst_audit_logs`)."""

from __future__ import annotations

import argparse
import json
import signal
import threading
import time
from datetime import UTC, datetime
from typing import Any

from confluent_kafka import KafkaError
from pydantic import ValidationError

from src.common.kafka_utils import make_consumer, make_producer, publish_dlq
from src.common.logging_utils import get_logger
from src.common.metrics import ComponentMetrics
from src.common.mongo_client import MongoReplicaRouter
from src.common.schemas import FraudAlertEvent
from src.config.settings import Settings, get_settings


class MongoAlertConsumer:
    def __init__(self, settings: Settings, group_id: str = "mongo-alerts-writer") -> None:
        self.settings = settings
        self.group_id = group_id
        self.logger = get_logger("consumer.mongo-alerts", level=settings.log_level)
        self.metrics = ComponentMetrics(name=group_id)
        self._stop_event = threading.Event()
        self.router = MongoReplicaRouter(settings)
        self.consumer = make_consumer(settings, group_id=group_id)
        self.dlq_producer = make_producer(settings, client_id=f"{group_id}-dlq")

    def request_stop(self) -> None:
        self._stop_event.set()

    def _upsert_alert(self, alert: FraudAlertEvent) -> bool:
        now = datetime.now(UTC)
        snap = dict(alert.transaction_snapshot)
        if isinstance(snap.get("tx_ts"), str):
            snap["tx_ts"] = datetime.fromisoformat(snap["tx_ts"].replace("Z", "+00:00"))
        elif isinstance(snap.get("tx_ts"), (int, float)):
            snap["tx_ts"] = datetime.fromtimestamp(snap["tx_ts"] / 1000.0, tz=UTC)

        doc = {
            "alert_id": alert.alert_id,
            "tx_id": alert.tx_id,
            "customer_id": alert.customer_id,
            "account_id": alert.account_id,
            "risk_score": float(alert.risk_score),
            "severity": alert.severity,
            "status": "OPEN",
            "triggered_rules": [r.model_dump() for r in alert.triggered_rules],
            "transaction_snapshot": snap,
            "evidence": alert.evidence,
            "status_history": [
                {
                    "status": "OPEN",
                    "changed_by": "scoring-engine",
                    "changed_at": now,
                    "note": "Alerte générée automatiquement",
                }
            ],
            "created_at": datetime.fromtimestamp(alert.scored_at_ms / 1000.0, tz=UTC),
            "updated_at": now,
        }
        audit_doc = {
            "log_id": f"LOG-{alert.alert_id}-CREATED",
            "alert_id": alert.alert_id,
            "action": "ALERT_CREATED",
            "actor": "scoring-engine",
            "details": {
                "tx_id": alert.tx_id,
                "risk_score": float(alert.risk_score),
                "severity": alert.severity,
                "rules": [r.rule_code for r in alert.triggered_rules],
            },
            "created_at": now,
        }

        def _op(db: Any) -> bool:
            res = db["fraud_alerts"].update_one(
                {"tx_id": alert.tx_id},
                {"$setOnInsert": doc},
                upsert=True,
            )
            is_new = res.upserted_id is not None
            if is_new:
                db["analyst_audit_logs"].update_one(
                    {"log_id": audit_doc["log_id"]},
                    {"$setOnInsert": audit_doc},
                    upsert=True,
                )
            return is_new

        return self.router.execute_with_failover(_op)

    def run(self, stop_after_idle_s: float | None = None) -> dict[str, Any]:
        if threading.current_thread() is threading.main_thread():
            signal.signal(signal.SIGINT, lambda *_: self.request_stop())
            signal.signal(signal.SIGTERM, lambda *_: self.request_stop())

        self.consumer.subscribe([self.settings.topic_alerts])
        self.logger.info(
            "Consumer MongoDB alertes démarré",
            extra={"extra_fields": {"topic": self.settings.topic_alerts, "mongo_mode": self.router.mode}},
        )
        last_msg_ts = time.monotonic()

        try:
            while not self._stop_event.is_set():
                msg = self.consumer.poll(timeout=0.25)
                if msg is None:
                    if stop_after_idle_s is not None and (time.monotonic() - last_msg_ts) >= stop_after_idle_s:
                        break
                    continue
                if msg.error():
                    if msg.error().code() != KafkaError._PARTITION_EOF:
                        self.logger.error("Erreur Kafka alertes", extra={"extra_fields": {"err": str(msg.error())}})
                    continue
                last_msg_ts = time.monotonic()
                t0 = time.perf_counter()
                try:
                    payload = json.loads(msg.value().decode("utf-8"))
                    alert = FraudAlertEvent.model_validate(payload)
                except (UnicodeDecodeError, json.JSONDecodeError, ValidationError) as exc:
                    self.metrics.record_error()
                    publish_dlq(
                        self.dlq_producer,
                        self.settings.topic_dlq,
                        self.settings.topic_alerts,
                        self.group_id,
                        msg.value(),
                        type(exc).__name__,
                        str(exc),
                        retries=0,
                        partition=msg.partition(),
                        offset=msg.offset(),
                    )
                    self.metrics.record_dlq()
                    self.consumer.commit(message=msg, asynchronous=False)
                    continue

                try:
                    is_new = self._upsert_alert(alert)
                    elapsed_ms = (time.perf_counter() - t0) * 1000.0
                    lag_ms = float(int(time.time() * 1000) - alert.scored_at_ms)
                    if is_new:
                        self.metrics.record_ok(elapsed_ms, lag_ms)
                        self.metrics.record_alert()
                    else:
                        self.metrics.record_duplicate()
                except Exception as exc:
                    self.metrics.record_error()
                    publish_dlq(
                        self.dlq_producer,
                        self.settings.topic_dlq,
                        self.settings.topic_alerts,
                        self.group_id,
                        msg.value(),
                        type(exc).__name__,
                        str(exc),
                        retries=self.settings.max_retries,
                        partition=msg.partition(),
                        offset=msg.offset(),
                    )
                    self.metrics.record_dlq()
                self.consumer.commit(message=msg, asynchronous=False)
        finally:
            self.consumer.close()
            self.dlq_producer.flush(timeout=5.0)
            self.router.close()
            snap = self.metrics.snapshot()
            self.logger.info("Consumer MongoDB alertes arrêté", extra={"extra_fields": snap})
        return snap


def main() -> None:
    parser = argparse.ArgumentParser(description="Consumer MongoDB fraud.alerts")
    parser.add_argument("--idle-stop", type=float, default=None)
    args = parser.parse_args()
    settings = get_settings()
    print(json.dumps(MongoAlertConsumer(settings).run(stop_after_idle_s=args.idle_stop), indent=2))


if __name__ == "__main__":
    main()
