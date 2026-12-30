"""Moteur de scoring temps réel (consomme `transactions.raw`, lit Redis + Neo4j, publie `fraud.alerts`).

Pour éviter toute race condition dans le bus découplé entre les consumers
Redis/Neo4j et le scoring :
- En mode découplé (par défaut), attend brièvement la disponibilité du snapshot
  point-in-time `tx:feat:{tx_id}` écrit par `redis-velocity-writer` et, pour les
  transferts / relations, la présence de `:ProcessedTx {tx_id}` dans Neo4j.
- Utilise `dedup:scored:{tx_id}` (`SET NX EX`) pour garantir 0 double alerte.
"""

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

from src.common.kafka_utils import make_consumer, make_producer
from src.common.logging_utils import get_logger
from src.common.metrics import ComponentMetrics
from src.common.neo4j_client import connect_neo4j
from src.common.redis_client import connect_redis
from src.common.schemas import FraudAlertEvent, TransactionEvent, severity_from_score
from src.config.settings import Settings, get_settings
from src.scoring.neo4j_queries import (
    detect_blacklisted_proximity,
    detect_circular_ring,
    detect_mule_sharing,
)
from src.scoring.rules import evaluate_rules


class ScoringEngine:
    def __init__(
        self,
        settings: Settings,
        group_id: str = "scoring-engine",
        wait_propagation_ms: int = 2000,
    ) -> None:
        self.settings = settings
        self.group_id = group_id
        self.wait_propagation_ms = wait_propagation_ms
        self.logger = get_logger("scoring.engine", level=settings.log_level)
        self.metrics = ComponentMetrics(name=group_id)
        self._stop_event = threading.Event()
        self.redis = connect_redis(settings)
        self.neo4j = connect_neo4j(settings)
        self.consumer = make_consumer(settings, group_id=group_id)
        self.producer = make_producer(settings, client_id="scoring-alerts-producer")
        self._predictions: list[dict[str, Any]] = []
        self._record_predictions_path = None

    def request_stop(self) -> None:
        self._stop_event.set()

    def _wait_redis_features(self, tx_id: str) -> dict[str, Any]:
        key = f"tx:feat:{tx_id}"
        deadline = time.monotonic() + (self.wait_propagation_ms / 1000.0)
        while time.monotonic() < deadline:
            raw = self.redis.hgetall(key)
            if raw:
                return {
                    "vel_count": int(raw.get("vel_count", 0)),
                    "vel_sum": float(raw.get("vel_sum", 0.0)),
                    "hll_devices": int(raw.get("hll_devices", 0)),
                    "hll_accounts_ip": int(raw.get("hll_accounts_ip", 0)),
                    "dist_km": float(raw.get("dist_km", 0.0)),
                    "speed_kmh": float(raw.get("speed_kmh", 0.0)),
                    "prev_country": raw.get("prev_country", ""),
                    "prev_ts": int(raw.get("prev_ts", 0)),
                    "mean_amount": float(raw.get("mean_amount", 0.0)),
                    "tx_count": int(raw.get("tx_count", 0)),
                    "bl_account": raw.get("bl_account") == "1",
                    "bl_device": raw.get("bl_device") == "1",
                    "bl_ip": raw.get("bl_ip") == "1",
                }
            time.sleep(0.01)
        return {}

    def _wait_neo4j_tx(self, session: Any, tx_id: str) -> bool:
        deadline = time.monotonic() + (self.wait_propagation_ms / 1000.0)
        while time.monotonic() < deadline:
            rec = session.run(
                "MATCH (p:ProcessedTx {tx_id: $tx_id}) RETURN p.tx_id AS ok",
                tx_id=tx_id,
            ).single()
            if rec is not None:
                return True
            time.sleep(0.02)
        return False

    def score_event(self, session: Any, ev: TransactionEvent) -> dict[str, Any]:
        t0 = time.perf_counter()
        # 1. Récupération des features Redis point-in-time (sans race condition)
        redis_feats = self._wait_redis_features(ev.tx_id)

        # 2. Attente courte de propagation Neo4j puis requêtes graphe ciblées
        self._wait_neo4j_tx(session, ev.tx_id)

        neo4j_ring = None
        if ev.event_type == "TRANSFER" and ev.counterparty_account_id:
            neo4j_ring = detect_circular_ring(
                session,
                ev.account_id,
                ev.timestamp_ms,
                self.settings.ring_window_ms,
            )

        neo4j_mule = detect_mule_sharing(
            session,
            ev.device_id,
            ev.ip_address,
            ev.timestamp_ms,
        )

        # Vérification de proximité blacklist uniquement si pertinent (optimisation + précision)
        neo4j_prox = detect_blacklisted_proximity(session, ev.account_id)

        # 3. Calcul du score explicable
        score, rules = evaluate_rules(
            self.settings,
            redis_feats=redis_feats,
            neo4j_ring=neo4j_ring,
            neo4j_mule=neo4j_mule,
            neo4j_prox=neo4j_prox,
        )
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        now_ms = int(time.time() * 1000)
        lag_ms = float(now_ms - ev.produced_at_ms) if ev.produced_at_ms else None

        is_alert = score >= self.settings.score_alert_threshold and len(rules) > 0
        result = {
            "tx_id": ev.tx_id,
            "account_id": ev.account_id,
            "risk_score": score,
            "is_alert": is_alert,
            "rules": [r.rule_code for r in rules],
            "score_latency_ms": round(elapsed_ms, 3),
        }

        if is_alert:
            alert = FraudAlertEvent(
                alert_id=f"ALT-{ev.tx_id[:12].upper()}",
                tx_id=ev.tx_id,
                customer_id=ev.customer_id,
                account_id=ev.account_id,
                risk_score=score,
                severity=severity_from_score(score),
                triggered_rules=rules,
                transaction_snapshot={
                    "tx_id": ev.tx_id,
                    "amount": ev.amount,
                    "currency": ev.currency,
                    "channel": ev.channel,
                    "merchant_id": ev.merchant_id,
                    "counterparty_account_id": ev.counterparty_account_id,
                    "device_id": ev.device_id,
                    "ip_address": ev.ip_address,
                    "city": ev.location.city,
                    "country": ev.location.country,
                    "tx_ts": ev.timestamp,
                },
                evidence={
                    "redis": redis_feats,
                    "neo4j": {
                        "circular_ring": neo4j_ring,
                        "mule_sharing": neo4j_mule,
                        "blacklist_proximity": neo4j_prox,
                    },
                    "pipeline_lag_ms": round(lag_ms, 2) if lag_ms is not None else 0.0,
                },
                scored_at_ms=now_ms,
                scored_at_iso=datetime.now(UTC).isoformat(),
            )
            self.producer.produce(
                self.settings.topic_alerts,
                key=ev.account_id.encode("utf-8"),
                value=json.dumps(alert.model_dump(), ensure_ascii=False).encode("utf-8"),
            )
            self.producer.poll(0)
            self.metrics.record_alert()

        self.metrics.record_ok(elapsed_ms, lag_ms)
        return result

    def run(
        self,
        stop_after_idle_s: float | None = None,
        predictions_out: str | None = None,
    ) -> dict[str, Any]:
        if threading.current_thread() is threading.main_thread():
            signal.signal(signal.SIGINT, lambda *_: self.request_stop())
            signal.signal(signal.SIGTERM, lambda *_: self.request_stop())

        self.consumer.subscribe([self.settings.topic_raw])
        self.logger.info(
            "Moteur de scoring démarré",
            extra={"extra_fields": {"threshold": self.settings.score_alert_threshold}},
        )
        last_msg_ts = time.monotonic()
        pred_file = open(predictions_out, "w", encoding="utf-8") if predictions_out else None

        try:
            with self.neo4j.session() as session:
                while not self._stop_event.is_set():
                    msg = self.consumer.poll(timeout=0.25)
                    if msg is None:
                        if stop_after_idle_s is not None and (time.monotonic() - last_msg_ts) >= stop_after_idle_s:
                            break
                        continue
                    if msg.error():
                        if msg.error().code() != KafkaError._PARTITION_EOF:
                            self.logger.error("Erreur Kafka scoring", extra={"extra_fields": {"err": str(msg.error())}})
                        continue
                    last_msg_ts = time.monotonic()
                    try:
                        ev = TransactionEvent.model_validate(json.loads(msg.value().decode("utf-8")))
                    except (UnicodeDecodeError, json.JSONDecodeError, ValidationError):
                        # La DLQ de transactions.raw est gérée par les consumers principaux
                        self.consumer.commit(message=msg, asynchronous=False)
                        continue

                    # Idempotence : ne score qu'une seule fois chaque tx_id
                    is_new = self.redis.set(
                        f"dedup:scored:{ev.tx_id}",
                        "1",
                        nx=True,
                        ex=self.settings.redis_dedup_ttl_seconds,
                    )
                    if not is_new:
                        self.metrics.record_duplicate()
                        self.consumer.commit(message=msg, asynchronous=False)
                        continue

                    res = self.score_event(session, ev)
                    if pred_file is not None:
                        pred_file.write(json.dumps(res, ensure_ascii=False) + "\n")
                    self.consumer.commit(message=msg, asynchronous=False)
        finally:
            if pred_file is not None:
                pred_file.close()
            self.producer.flush(timeout=10.0)
            self.consumer.close()
            self.neo4j.close()
            self.redis.close()
            snap = self.metrics.snapshot()
            self.logger.info("Moteur de scoring arrêté", extra={"extra_fields": snap})
        return snap


def main() -> None:
    parser = argparse.ArgumentParser(description="Moteur de scoring temps réel")
    parser.add_argument("--idle-stop", type=float, default=None)
    parser.add_argument("--predictions-out", type=str, default=None)
    args = parser.parse_args()
    settings = get_settings()
    engine = ScoringEngine(settings)
    print(json.dumps(engine.run(stop_after_idle_s=args.idle_stop, predictions_out=args.predictions_out), indent=2))


if __name__ == "__main__":
    main()
