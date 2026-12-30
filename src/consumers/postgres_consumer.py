"""Consumer PostgreSQL 17 (témoin 3NF, activé uniquement pour les benchmarks)."""

from __future__ import annotations

import argparse
import json
import time

from src.common.postgres_client import connect_postgres
from src.common.schemas import TransactionEvent
from src.config.settings import Settings, get_settings
from src.consumers.base import BaseTransactionConsumer


class PostgresTransactionConsumer(BaseTransactionConsumer):
    def __init__(
        self,
        settings: Settings,
        group_id: str = "postgres-bench-writer",
        batch_size: int = 100,
    ) -> None:
        super().__init__(settings=settings, group_id=group_id, batch_size=batch_size, flush_interval_s=0.2)
        self.conn = connect_postgres(settings, autocommit=False)

    def process_batch(self, events: list[TransactionEvent]) -> list[tuple[float, float | None, bool]]:
        t0 = time.perf_counter()
        now_ms = int(time.time() * 1000)
        dup_flags: list[bool] = []
        cur = self.conn.cursor()
        try:
            for ev in events:
                cur.execute(
                    """
                    INSERT INTO devices (device_id, fingerprint)
                    VALUES (%s, %s) ON CONFLICT (device_id) DO NOTHING
                    """,
                    (ev.device_id, f"auto_{ev.device_id}"),
                )
                cur.execute(
                    """
                    INSERT INTO ips (ip_address, country)
                    VALUES (%s, %s) ON CONFLICT (ip_address) DO NOTHING
                    """,
                    (ev.ip_address, ev.location.country),
                )
                cur.execute(
                    """
                    INSERT INTO transactions (
                        tx_id, event_type, account_id, counterparty_account_id,
                        customer_id, merchant_id, merchant_category, device_id,
                        ip_address, amount, currency, channel, city, country,
                        lat, lon, tx_ts, tx_epoch_ms
                    ) VALUES (
                        %s, %s, %s, %s, %s, %s, %s, %s,
                        %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
                    ) ON CONFLICT (tx_id) DO NOTHING
                    RETURNING tx_id
                    """,
                    (
                        ev.tx_id, ev.event_type, ev.account_id, ev.counterparty_account_id,
                        ev.customer_id, ev.merchant_id, ev.merchant_category, ev.device_id,
                        ev.ip_address, ev.amount, ev.currency, ev.channel, ev.location.city,
                        ev.location.country, ev.location.lat, ev.location.lon,
                        ev.dt_utc, ev.timestamp_ms,
                    ),
                )
                inserted = cur.fetchone() is not None
                dup_flags.append(not inserted)
                if inserted:
                    cur.execute(
                        """
                        INSERT INTO account_devices (account_id, device_id, first_seen, last_seen, usage_count)
                        VALUES (%s, %s, %s, %s, 1)
                        ON CONFLICT (account_id, device_id) DO UPDATE SET
                            last_seen = GREATEST(account_devices.last_seen, EXCLUDED.last_seen),
                            usage_count = account_devices.usage_count + 1
                        """,
                        (ev.account_id, ev.device_id, ev.dt_utc, ev.dt_utc),
                    )
                    cur.execute(
                        """
                        INSERT INTO account_ips (account_id, ip_address, first_seen, last_seen, usage_count)
                        VALUES (%s, %s, %s, %s, 1)
                        ON CONFLICT (account_id, ip_address) DO UPDATE SET
                            last_seen = GREATEST(account_ips.last_seen, EXCLUDED.last_seen),
                            usage_count = account_ips.usage_count + 1
                        """,
                        (ev.account_id, ev.ip_address, ev.dt_utc, ev.dt_utc),
                    )
            self.conn.commit()
        finally:
            cur.close()
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        per_ev = elapsed_ms / len(events)
        return [
            (per_ev, float(now_ms - ev.produced_at_ms) if ev.produced_at_ms else None, is_dup)
            for ev, is_dup in zip(events, dup_flags, strict=True)
        ]

    def close(self) -> None:
        self.conn.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Consumer PostgreSQL témoin")
    parser.add_argument("--batch-size", type=int, default=100)
    parser.add_argument("--idle-stop", type=float, default=None)
    args = parser.parse_args()
    settings = get_settings()
    consumer = PostgresTransactionConsumer(settings, batch_size=args.batch_size)
    print(json.dumps(consumer.run(stop_after_idle_s=args.idle_stop), indent=2))


if __name__ == "__main__":
    main()
