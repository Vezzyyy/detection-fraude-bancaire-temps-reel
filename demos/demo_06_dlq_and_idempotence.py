"""Démo 06 — Redpanda DLQ & Idempotence : rejeu de doublons et JSON corrompu."""

from __future__ import annotations

import json
import sys
import uuid
from datetime import UTC, datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from confluent_kafka import KafkaError
from rich.console import Console
from rich.panel import Panel

from src.common.kafka_utils import make_consumer, make_producer
from src.common.redis_client import connect_redis, load_lua_script
from src.config.settings import get_settings
from src.consumers.redis_consumer import RedisTransactionConsumer

console = Console()


def main() -> None:
    settings = get_settings()
    run_id = uuid.uuid4().hex[:8]
    test_topic = f"demo.dlq.raw.{run_id}"
    test_dlq = f"demo.dlq.out.{run_id}"

    console.print(Panel.fit(
        "[bold cyan]DÉMO 06 — Dead-Letter Queue (DLQ) & Idempotence sur Redpanda[/bold cyan]",
        border_style="cyan",
    ))

    producer = make_producer(settings, client_id=f"demo-dlq-{run_id}")
    tx_id = str(uuid.uuid4())
    acc_id = f"DLQ-ACC-{run_id}"
    valid_tx = {
        "tx_id": tx_id,
        "event_type": "PAYMENT",
        "account_id": acc_id,
        "customer_id": "CUST-DEMO",
        "device_id": "DEV-DEMO",
        "ip_address": "41.10.20.30",
        "amount": 150.0,
        "currency": "EUR",
        "channel": "CARD",
        "location": {"city": "Rabat", "country": "MA", "lat": 34.02, "lon": -6.84},
        "timestamp": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
        "timestamp_ms": int(datetime.now(UTC).timestamp() * 1000),
    }

    # 1. Publier 3 copies du même tx_id + 1 JSON corrompu
    for _ in range(3):
        producer.produce(test_topic, key=acc_id.encode(), value=json.dumps(valid_tx).encode())
    producer.produce(test_topic, key=b"BAD", value=b'{"tx_id":"CORRUPT", broken')
    producer.flush(timeout=10.0)
    console.print("[bold]1. Envoyé dans Redpanda :[/bold] 3× même `tx_id` (doublons) + 1× JSON corrompu.")

    # 2. Exécuter le consumer Redis en pointant sur le topic de démo DLQ
    from dataclasses import replace
    demo_settings = replace(settings, topic_raw=test_topic, topic_dlq=test_dlq)
    consumer = RedisTransactionConsumer(demo_settings, group_id=f"demo-dlq-grp-{run_id}")
    snap = consumer.run(stop_after_idle_s=3.0)

    r = connect_redis(settings)
    zcard = r.zcard(f"vel:{acc_id}")
    r.delete(f"vel:{acc_id}", f"hll:devices:{acc_id}", "hll:accounts:41.10.20.30", f"acct:state:{acc_id}", f"dedup:{tx_id}", f"tx:feat:{tx_id}")
    r.close()
    _ = load_lua_script

    console.print(f"[bold]2. Résultat consumer :[/bold] processed=[green]{snap['processed']}[/green], duplicates=[yellow]{snap['duplicates']}[/yellow], dlq_sent=[red]{snap['dlq_sent']}[/red]")
    console.print(f"[bold]3. ZCARD réel dans Redis :[/bold] [green]{zcard}[/green] (attendu : 1 → 0 double-comptage !)")

    # 4. Inspecter l'enveloppe dans la DLQ
    dlq_reader = make_consumer(demo_settings, group_id=f"demo-dlq-read-{run_id}")
    dlq_reader.subscribe([test_dlq])
    msg = dlq_reader.poll(timeout=5.0)
    if msg is not None and not msg.error():
        console.print(Panel(msg.value().decode("utf-8"), title="4. Enveloppe reçue dans la DLQ", border_style="red"))
    elif msg is not None and msg.error() and msg.error().code() != KafkaError._PARTITION_EOF:
        console.print(f"[red]Erreur lecture DLQ : {msg.error()}[/red]")
    dlq_reader.close()


if __name__ == "__main__":
    main()
