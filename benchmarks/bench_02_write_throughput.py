"""Benchmark 2 : Débit d'écriture massif Cassandra vs PostgreSQL (tx/s, latence p95, disque)."""

from __future__ import annotations

import argparse
import json
import subprocess
import time
from decimal import Decimal
from pathlib import Path
from typing import Any
from uuid import UUID

from cassandra.concurrent import execute_concurrent_with_args

from benchmarks.utils import save_bar_chart, save_csv, save_json
from src.common.cassandra_client import connect_cassandra
from src.common.metrics import percentiles
from src.common.postgres_client import connect_postgres
from src.common.schemas import TransactionEvent
from src.config.settings import Settings, get_settings


def _cass_disk_bytes() -> int:
    try:
        out = subprocess.check_output(
            ["docker", "exec", "fraud-cassandra", "du", "-sb", "/var/lib/cassandra/data/fraud_ks"],
            text=True,
            timeout=10,
        )
        return int(out.strip().split()[0])
    except Exception:
        return 0


def _pg_disk_bytes(settings: Settings) -> int:
    conn = None
    cur = None
    try:
        conn = connect_postgres(settings, autocommit=True)
        cur = conn.cursor()
        cur.execute("SELECT pg_total_relation_size('transactions')")
        return int(cur.fetchone()[0])
    except Exception:
        return 0
    finally:
        if cur is not None:
            cur.close()
        if conn is not None:
            conn.close()


def run_benchmark(
    settings: Settings,
    tx_file: Path,
    limit: int = 5000,
    batch_size: int = 100,
) -> dict[str, Any]:
    events: list[TransactionEvent] = []
    with tx_file.open("r", encoding="utf-8") as f:
        for line in f:
            if len(events) >= limit:
                break
            events.append(TransactionEvent.model_validate(json.loads(line)))

    # 1. Benchmark Cassandra (concurrent async inserts)
    cluster, session = connect_cassandra(settings)
    cass_lats: list[float] = []
    try:
        stmt = session.prepare(
            """
            INSERT INTO transactions_by_account_month (
                account_id, year_month, tx_ts, tx_id, event_type,
                counterparty_account_id, customer_id, merchant_id,
                merchant_category, device_id, ip_address, amount,
                currency, channel, city, country, lat, lon, ingested_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, toTimestamp(now()))
            """
        )
        t_cass_start = time.perf_counter()
        for i in range(0, len(events), batch_size):
            batch = events[i : i + batch_size]
            args = [
                (
                    ev.account_id, ev.year_month, ev.dt_utc.replace(tzinfo=None),
                    UUID(ev.tx_id), ev.event_type, ev.counterparty_account_id,
                    ev.customer_id, ev.merchant_id, ev.merchant_category,
                    ev.device_id, ev.ip_address, Decimal(str(round(ev.amount, 2))),
                    ev.currency, ev.channel, ev.location.city, ev.location.country,
                    ev.location.lat, ev.location.lon,
                )
                for ev in batch
            ]
            t0 = time.perf_counter()
            execute_concurrent_with_args(session, stmt, args, concurrency=32, raise_on_first_error=True)
            cass_lats.append((time.perf_counter() - t0) * 1000.0)
        cass_elapsed = max(0.001, time.perf_counter() - t_cass_start)
    finally:
        cluster.shutdown()

    # 2. Benchmark PostgreSQL (insert transactionnel par lot + index B-Tree + FK)
    pg_lats: list[float] = []
    conn = connect_postgres(settings, autocommit=False)
    cur = conn.cursor()
    try:
        t_pg_start = time.perf_counter()
        for i in range(0, len(events), batch_size):
            batch = events[i : i + batch_size]
            t0 = time.perf_counter()
            cur.executemany(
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
                """,
                [
                    (
                        ev.tx_id, ev.event_type, ev.account_id, ev.counterparty_account_id,
                        ev.customer_id, ev.merchant_id, ev.merchant_category, ev.device_id,
                        ev.ip_address, ev.amount, ev.currency, ev.channel, ev.location.city,
                        ev.location.country, ev.location.lat, ev.location.lon,
                        ev.dt_utc, ev.timestamp_ms,
                    )
                    for ev in batch
                ],
            )
            conn.commit()
            pg_lats.append((time.perf_counter() - t0) * 1000.0)
        pg_elapsed = max(0.001, time.perf_counter() - t_pg_start)
    finally:
        cur.close()
        conn.close()

    cass_disk = _cass_disk_bytes()
    pg_disk = _pg_disk_bytes(settings)
    cass_tps = round(len(events) / cass_elapsed, 1)
    pg_tps = round(len(events) / pg_elapsed, 1)

    results = {
        "benchmark": "write_throughput_cassandra_vs_postgres",
        "tx_count": len(events),
        "batch_size": batch_size,
        "cassandra": {
            "elapsed_s": round(cass_elapsed, 3),
            "tx_per_s": cass_tps,
            "batch_latency": percentiles(cass_lats),
            "disk_bytes": cass_disk,
            "disk_mb": round(cass_disk / (1024 * 1024), 2),
        },
        "postgres": {
            "elapsed_s": round(pg_elapsed, 3),
            "tx_per_s": pg_tps,
            "batch_latency": percentiles(pg_lats),
            "disk_bytes": pg_disk,
            "disk_mb": round(pg_disk / (1024 * 1024), 2),
        },
    }
    save_json("02_write_throughput", results)
    save_csv(
        "02_write_throughput",
        [
            {
                "engine": "cassandra",
                "tx_count": len(events),
                "elapsed_s": results["cassandra"]["elapsed_s"],
                "tx_per_s": cass_tps,
                "batch_p95_ms": results["cassandra"]["batch_latency"]["p95_ms"],
                "disk_mb": results["cassandra"]["disk_mb"],
            },
            {
                "engine": "postgres",
                "tx_count": len(events),
                "elapsed_s": results["postgres"]["elapsed_s"],
                "tx_per_s": pg_tps,
                "batch_p95_ms": results["postgres"]["batch_latency"]["p95_ms"],
                "disk_mb": results["postgres"]["disk_mb"],
            },
        ],
    )
    save_bar_chart(
        "02_write_throughput.png",
        f"Débit d'ingestion ({len(events)} transactions, lots de {batch_size})",
        "Moteur",
        "Débit (tx/s)",
        ["Cassandra 5.0", "PostgreSQL 17"],
        {"tx/s": [cass_tps, pg_tps]},
    )
    return results


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--scale", default="small")
    parser.add_argument("--limit", type=int, default=5000)
    parser.add_argument("--batch-size", type=int, default=100)
    args = parser.parse_args()
    settings = get_settings()
    tx_file = settings.data_dir / args.scale / "transactions.jsonl"
    print(json.dumps(run_benchmark(settings, tx_file, args.limit, args.batch_size), indent=2))


if __name__ == "__main__":
    main()
