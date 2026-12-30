"""Tests d'intégration de l'idempotence des upserts Neo4j."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime

from src.common.neo4j_client import connect_neo4j
from src.common.schemas import Location, TransactionEvent
from src.config.settings import get_settings
from src.consumers.neo4j_consumer import write_neo4j_batch


def test_neo4j_merge_replay_does_not_duplicate_nodes_or_relationships() -> None:
    settings = get_settings()
    driver = connect_neo4j(settings)
    tag = uuid.uuid4().hex[:8].upper()
    now_ms = int(datetime.now(UTC).timestamp() * 1000)
    event = TransactionEvent(
        tx_id=str(uuid.uuid4()),
        event_type="TRANSFER",
        account_id=f"TEST_ACC_{tag}",
        counterparty_account_id=f"TEST_COUNTERPARTY_{tag}",
        customer_id=f"TEST_CUST_{tag}",
        merchant_id=f"TEST_MERCHANT_{tag}",
        merchant_category="TEST",
        device_id=f"TEST_DEVICE_{tag}",
        ip_address="192.0.2.42",
        amount=25.0,
        currency="EUR",
        channel="TRANSFER",
        location=Location(city="Paris", country="FR", lat=48.8566, lon=2.3522),
        timestamp=datetime.fromtimestamp(now_ms / 1000, UTC).isoformat(),
        timestamp_ms=now_ms,
    )
    try:
        with driver.session() as session:
            session.run(
                "CREATE CONSTRAINT processed_tx_id_unique IF NOT EXISTS "
                "FOR (p:ProcessedTx) REQUIRE p.tx_id IS UNIQUE"
            ).consume()
            write_neo4j_batch(session, [event])
            write_neo4j_batch(session, [event])

            processed = session.run(
                "MATCH (p:ProcessedTx {tx_id: $tx}) RETURN count(p) AS count",
                tx=event.tx_id,
            ).single()
            transferred = session.run(
                """
                MATCH (:Account {account_id: $account})-[r:TRANSFERRED {tx_id: $tx}]->
                      (:Account {account_id: $counterparty})
                RETURN count(r) AS count
                """,
                account=event.account_id,
                tx=event.tx_id,
                counterparty=event.counterparty_account_id,
            ).single()
            paid = session.run(
                """
                MATCH (:Account {account_id: $account})-[r:PAID_AT {tx_id: $tx}]->
                      (:Merchant {merchant_id: $merchant})
                RETURN count(r) AS count
                """,
                account=event.account_id,
                tx=event.tx_id,
                merchant=event.merchant_id,
            ).single()
            device = session.run(
                """
                MATCH (:Account {account_id: $account})-[r:USED_DEVICE]->
                      (:Device {device_id: $device})
                RETURN count(r) AS count, sum(r.count) AS total
                """,
                account=event.account_id,
                device=event.device_id,
            ).single()
            ip = session.run(
                """
                MATCH (:Account {account_id: $account})-[r:CONNECTED_FROM]->
                      (:IP {address: $ip})
                RETURN count(r) AS count, sum(r.count) AS total
                """,
                account=event.account_id,
                ip=event.ip_address,
            ).single()

            assert processed["count"] == 1
            assert transferred["count"] == 1
            assert paid["count"] == 1
            assert device["count"] == 1 and device["total"] == 1
            assert ip["count"] == 1 and ip["total"] == 1
    finally:
        with driver.session() as session:
            session.run(
                """
                MATCH (n)
                WHERE n.account_id IN $accounts
                   OR n.customer_id = $customer
                   OR n.device_id = $device
                   OR n.address = $ip
                   OR n.merchant_id = $merchant
                   OR n.tx_id = $tx
                DETACH DELETE n
                """,
                accounts=[event.account_id, event.counterparty_account_id],
                customer=event.customer_id,
                device=event.device_id,
                ip=event.ip_address,
                merchant=event.merchant_id,
                tx=event.tx_id,
            ).consume()
        driver.close()
