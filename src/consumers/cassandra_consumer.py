"""Consumer Apache Cassandra — Historique immuable + salting anti-hot-partition."""

from __future__ import annotations

import argparse
import json
import time
from decimal import Decimal
from typing import Any
from uuid import UUID

from cassandra import ConsistencyLevel
from cassandra.concurrent import execute_concurrent_with_args

from src.common.cassandra_client import connect_cassandra
from src.common.hashing import compute_salt_bucket
from src.common.schemas import TransactionEvent
from src.config.settings import Settings, get_settings
from src.consumers.base import BaseTransactionConsumer


class CassandraTransactionConsumer(BaseTransactionConsumer):
    def __init__(
        self,
        settings: Settings,
        group_id: str = "cassandra-writer",
        batch_size: int = 100,
        consistency: int | None = None,
    ) -> None:
        super().__init__(settings=settings, group_id=group_id, batch_size=batch_size, flush_interval_s=0.2)
        self.cluster, self.session = connect_cassandra(settings)
        cl = consistency if consistency is not None else (
            ConsistencyLevel.LOCAL_QUORUM if settings.cassandra_rf >= 3 else ConsistencyLevel.ONE
        )
        self.stmt_by_account = self.session.prepare(
            """
            INSERT INTO transactions_by_account_month (
                account_id, year_month, tx_ts, tx_id, event_type,
                counterparty_account_id, customer_id, merchant_id,
                merchant_category, device_id, ip_address, amount,
                currency, channel, city, country, lat, lon, ingested_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, toTimestamp(now()))
            """
        )
        self.stmt_by_merchant_bucket = self.session.prepare(
            """
            INSERT INTO transactions_by_merchant_bucket (
                merchant_id, year_month, salt_bucket, tx_ts, tx_id,
                account_id, customer_id, merchant_category, device_id,
                ip_address, amount, currency, channel, country
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """
        )
        self.stmt_by_merchant_unbucketed = self.session.prepare(
            """
            INSERT INTO transactions_by_merchant_unbucketed (
                merchant_id, year_month, tx_ts, tx_id,
                account_id, amount, currency, channel
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """
        )
        self.stmt_by_id = self.session.prepare(
            """
            INSERT INTO transactions_by_id (
                tx_id, event_type, account_id, counterparty_account_id,
                customer_id, merchant_id, merchant_category, device_id,
                ip_address, amount, currency, channel, city, country,
                lat, lon, tx_ts, ingested_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, toTimestamp(now()))
            """
        )
        for stmt in (
            self.stmt_by_account,
            self.stmt_by_merchant_bucket,
            self.stmt_by_merchant_unbucketed,
            self.stmt_by_id,
        ):
            stmt.consistency_level = cl

    def process_batch(self, events: list[TransactionEvent]) -> list[tuple[float, float | None, bool]]:
        t0 = time.perf_counter()
        acct_args: list[tuple[Any, ...]] = []
        id_args: list[tuple[Any, ...]] = []
        mrc_bucket_args: list[tuple[Any, ...]] = []
        mrc_unbucket_args: list[tuple[Any, ...]] = []

        now_ms = int(time.time() * 1000)
        lags: list[float | None] = []
        for ev in events:
            tx_uuid = UUID(ev.tx_id)
            ts = ev.dt_utc.replace(tzinfo=None)
            ym = ev.year_month
            amt = Decimal(str(round(ev.amount, 2)))
            acct_args.append(
                (
                    ev.account_id, ym, ts, tx_uuid, ev.event_type,
                    ev.counterparty_account_id, ev.customer_id, ev.merchant_id,
                    ev.merchant_category, ev.device_id, ev.ip_address, amt,
                    ev.currency, ev.channel, ev.location.city, ev.location.country,
                    ev.location.lat, ev.location.lon,
                )
            )
            id_args.append(
                (
                    tx_uuid, ev.event_type, ev.account_id, ev.counterparty_account_id,
                    ev.customer_id, ev.merchant_id, ev.merchant_category, ev.device_id,
                    ev.ip_address, amt, ev.currency, ev.channel, ev.location.city,
                    ev.location.country, ev.location.lat, ev.location.lon, ts,
                )
            )
            if ev.merchant_id:
                bucket = compute_salt_bucket(ev.tx_id, self.settings.cassandra_salt_buckets)
                mrc_bucket_args.append(
                    (
                        ev.merchant_id, ym, bucket, ts, tx_uuid,
                        ev.account_id, ev.customer_id, ev.merchant_category,
                        ev.device_id, ev.ip_address, amt, ev.currency,
                        ev.channel, ev.location.country,
                    )
                )
                mrc_unbucket_args.append(
                    (ev.merchant_id, ym, ts, tx_uuid, ev.account_id, amt, ev.currency, ev.channel)
                )
            lags.append(float(now_ms - ev.produced_at_ms) if ev.produced_at_ms else None)

        execute_concurrent_with_args(self.session, self.stmt_by_account, acct_args, concurrency=32, raise_on_first_error=True)
        execute_concurrent_with_args(self.session, self.stmt_by_id, id_args, concurrency=32, raise_on_first_error=True)
        if mrc_bucket_args:
            execute_concurrent_with_args(
                self.session, self.stmt_by_merchant_bucket, mrc_bucket_args, concurrency=32, raise_on_first_error=True
            )
            execute_concurrent_with_args(
                self.session, self.stmt_by_merchant_unbucketed, mrc_unbucket_args, concurrency=32, raise_on_first_error=True
            )

        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        per_ev = elapsed_ms / len(events)
        return [(per_ev, lag, False) for lag in lags]

    def close(self) -> None:
        self.cluster.shutdown()


def main() -> None:
    parser = argparse.ArgumentParser(description="Consumer Cassandra")
    parser.add_argument("--batch-size", type=int, default=100)
    parser.add_argument("--idle-stop", type=float, default=None)
    args = parser.parse_args()
    settings = get_settings()
    consumer = CassandraTransactionConsumer(settings, batch_size=args.batch_size)
    print(json.dumps(consumer.run(stop_after_idle_s=args.idle_stop), indent=2))


if __name__ == "__main__":
    main()
