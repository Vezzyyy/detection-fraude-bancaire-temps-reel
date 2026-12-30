"""Consumer Neo4j — Alimentation graphe idempotente (MERGE + UNWIND batch)."""

from __future__ import annotations

import argparse
import json
import time
from typing import Any

from src.common.neo4j_client import connect_neo4j
from src.common.schemas import TransactionEvent
from src.config.settings import Settings, get_settings
from src.consumers.base import BaseTransactionConsumer

CYPHER_UPSERT_BATCH = """
UNWIND $rows AS tx
MERGE (seen:ProcessedTx {tx_id: tx.tx_id})
ON CREATE SET seen.ts = tx.ts, seen.is_new = true
ON MATCH SET seen.is_new = false

MERGE (c:Customer {customer_id: tx.customer_id})
MERGE (a:Account {account_id: tx.account_id})
ON CREATE SET a.status = 'ACTIVE', a.created_at = tx.ts
MERGE (c)-[:OWNS]->(a)

MERGE (d:Device {device_id: tx.device_id})
MERGE (i:IP {address: tx.ip_address})
ON CREATE SET i.country = tx.country, i.is_proxy = false

MERGE (a)-[ud:USED_DEVICE]->(d)
ON CREATE SET ud.first_seen = tx.ts, ud.last_seen = tx.ts, ud.count = CASE WHEN seen.is_new THEN 1 ELSE 0 END
ON MATCH SET
    ud.last_seen = CASE WHEN tx.ts > coalesce(ud.last_seen, 0) THEN tx.ts ELSE ud.last_seen END,
    ud.count = coalesce(ud.count, 0) + CASE WHEN seen.is_new THEN 1 ELSE 0 END

MERGE (a)-[cf:CONNECTED_FROM]->(i)
ON CREATE SET cf.last_seen = tx.ts, cf.count = CASE WHEN seen.is_new THEN 1 ELSE 0 END
ON MATCH SET
    cf.last_seen = CASE WHEN tx.ts > coalesce(cf.last_seen, 0) THEN tx.ts ELSE cf.last_seen END,
    cf.count = coalesce(cf.count, 0) + CASE WHEN seen.is_new THEN 1 ELSE 0 END

FOREACH (_ IN CASE WHEN tx.counterparty_account_id IS NOT NULL THEN [1] ELSE [] END |
    MERGE (b:Account {account_id: tx.counterparty_account_id})
    ON CREATE SET b.status = 'ACTIVE', b.created_at = tx.ts
    MERGE (a)-[tr:TRANSFERRED {tx_id: tx.tx_id}]->(b)
    ON CREATE SET tr.amount = tx.amount, tr.ts = tx.ts, tr.currency = tx.currency
)

FOREACH (_ IN CASE WHEN tx.merchant_id IS NOT NULL THEN [1] ELSE [] END |
    MERGE (m:Merchant {merchant_id: tx.merchant_id})
    ON CREATE SET m.category = coalesce(tx.merchant_category, 'UNKNOWN')
    MERGE (a)-[pa:PAID_AT {tx_id: tx.tx_id}]->(m)
    ON CREATE SET pa.amount = tx.amount, pa.ts = tx.ts, pa.currency = tx.currency
)
"""


def write_neo4j_batch(session: Any, events: list[TransactionEvent]) -> int:
    rows = [
        {
            "tx_id": ev.tx_id,
            "customer_id": ev.customer_id,
            "account_id": ev.account_id,
            "counterparty_account_id": ev.counterparty_account_id,
            "merchant_id": ev.merchant_id,
            "merchant_category": ev.merchant_category,
            "device_id": ev.device_id,
            "ip_address": ev.ip_address,
            "country": ev.location.country,
            "amount": float(ev.amount),
            "currency": ev.currency,
            "ts": int(ev.timestamp_ms),
        }
        for ev in events
    ]
    session.run(CYPHER_UPSERT_BATCH, rows=rows).consume()
    return len(rows)


class Neo4jTransactionConsumer(BaseTransactionConsumer):
    def __init__(
        self,
        settings: Settings,
        group_id: str = "neo4j-graph-writer",
        batch_size: int = 100,
    ) -> None:
        super().__init__(settings=settings, group_id=group_id, batch_size=batch_size, flush_interval_s=0.15)
        self.driver = connect_neo4j(settings)
        with self.driver.session() as session:
            session.run(
                "CREATE CONSTRAINT processed_tx_id_unique IF NOT EXISTS "
                "FOR (p:ProcessedTx) REQUIRE p.tx_id IS UNIQUE"
            ).consume()

    def process_batch(self, events: list[TransactionEvent]) -> list[tuple[float, float | None, bool]]:
        t0 = time.perf_counter()
        now_ms = int(time.time() * 1000)
        with self.driver.session() as session:
            write_neo4j_batch(session, events)
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        per_ev = elapsed_ms / len(events)
        return [
            (per_ev, float(now_ms - ev.produced_at_ms) if ev.produced_at_ms else None, False)
            for ev in events
        ]

    def close(self) -> None:
        self.driver.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Consumer Neo4j (Graphe)")
    parser.add_argument("--batch-size", type=int, default=100)
    parser.add_argument("--idle-stop", type=float, default=None)
    args = parser.parse_args()
    settings = get_settings()
    consumer = Neo4jTransactionConsumer(settings, batch_size=args.batch_size)
    print(json.dumps(consumer.run(stop_after_idle_s=args.idle_stop), indent=2))


if __name__ == "__main__":
    main()
