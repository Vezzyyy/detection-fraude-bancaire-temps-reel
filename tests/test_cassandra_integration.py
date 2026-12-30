"""Tests d'intégration de la modélisation Cassandra et de son TTL."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from uuid import UUID

from src.common.hashing import compute_salt_bucket
from src.common.schemas import Location, TransactionEvent
from src.config.settings import get_settings
from src.consumers.cassandra_consumer import CassandraTransactionConsumer


def test_cassandra_time_bucket_salt_bucket_and_table_ttl() -> None:
    settings = get_settings()
    tag = uuid.uuid4().hex[:8].upper()
    now = datetime.now(UTC)
    event = TransactionEvent(
        tx_id=str(uuid.uuid4()),
        event_type="PAYMENT",
        account_id=f"TEST_ACC_{tag}",
        customer_id=f"TEST_CUST_{tag}",
        merchant_id=f"TEST_MRC_{tag}",
        merchant_category="TEST",
        device_id=f"TEST_DEV_{tag}",
        ip_address="192.0.2.31",
        amount=12.5,
        currency="EUR",
        channel="CARD",
        location=Location(city="Paris", country="FR", lat=48.8566, lon=2.3522),
        timestamp=now.isoformat(),
        timestamp_ms=int(now.timestamp() * 1000),
    )
    tx_uuid = UUID(event.tx_id)
    tx_ts = event.dt_utc.replace(tzinfo=None)
    salt_bucket = compute_salt_bucket(event.tx_id, settings.cassandra_salt_buckets)
    consumer = CassandraTransactionConsumer(settings, group_id=f"test-cassandra-{tag}", batch_size=1)

    try:
        consumer.process_batch([event])

        by_account = consumer.session.execute(
            """
            SELECT tx_id FROM transactions_by_account_month
            WHERE account_id = %s AND year_month = %s AND tx_ts = %s AND tx_id = %s
            """,
            (event.account_id, event.year_month, tx_ts, tx_uuid),
        ).one()
        by_merchant = consumer.session.execute(
            """
            SELECT salt_bucket, tx_id FROM transactions_by_merchant_bucket
            WHERE merchant_id = %s AND year_month = %s AND salt_bucket = %s
              AND tx_ts = %s AND tx_id = %s
            """,
            (event.merchant_id, event.year_month, salt_bucket, tx_ts, tx_uuid),
        ).one()
        by_id = consumer.session.execute(
            "SELECT tx_id FROM transactions_by_id WHERE tx_id = %s", (tx_uuid,)
        ).one()

        assert by_account is not None and by_account.tx_id == tx_uuid
        assert by_merchant is not None and by_merchant.salt_bucket == salt_bucket
        assert by_id is not None and by_id.tx_id == tx_uuid

        tables = consumer.session.execute(
            """
            SELECT table_name, default_time_to_live
            FROM system_schema.tables
            WHERE keyspace_name = %s
            """,
            (settings.cassandra_keyspace,),
        )
        ttl_by_table = {row.table_name: row.default_time_to_live for row in tables}
        for table in (
            "transactions_by_account_month",
            "transactions_by_merchant_bucket",
            "transactions_by_merchant_unbucketed",
            "transactions_by_id",
        ):
            assert ttl_by_table[table] == settings.cassandra_default_ttl_seconds
    finally:
        consumer.session.execute(
            """
            DELETE FROM transactions_by_account_month
            WHERE account_id = %s AND year_month = %s AND tx_ts = %s AND tx_id = %s
            """,
            (event.account_id, event.year_month, tx_ts, tx_uuid),
        )
        consumer.session.execute(
            """
            DELETE FROM transactions_by_merchant_bucket
            WHERE merchant_id = %s AND year_month = %s AND salt_bucket = %s
              AND tx_ts = %s AND tx_id = %s
            """,
            (event.merchant_id, event.year_month, salt_bucket, tx_ts, tx_uuid),
        )
        consumer.session.execute(
            """
            DELETE FROM transactions_by_merchant_unbucketed
            WHERE merchant_id = %s AND year_month = %s AND tx_ts = %s AND tx_id = %s
            """,
            (event.merchant_id, event.year_month, tx_ts, tx_uuid),
        )
        consumer.session.execute(
            "DELETE FROM transactions_by_id WHERE tx_id = %s", (tx_uuid,)
        )
        consumer.consumer.close()
        consumer.dlq_producer.flush(timeout=5.0)
        consumer.close()
