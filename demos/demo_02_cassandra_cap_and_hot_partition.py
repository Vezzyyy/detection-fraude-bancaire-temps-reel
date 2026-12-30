"""Démo 02 — Cassandra Internals : Hot Partition vs Salt Bucket, TRACING ON et CAP."""

from __future__ import annotations

import argparse
import sys
import time
import uuid
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from cassandra import ConsistencyLevel
from cassandra.concurrent import execute_concurrent_with_args
from cassandra.query import SimpleStatement
from rich.console import Console
from rich.panel import Panel
from rich.table import Table

from src.common.cassandra_client import connect_cassandra
from src.common.hashing import compute_salt_bucket
from src.config.settings import get_settings

console = Console()


def main() -> None:
    parser = argparse.ArgumentParser(description="Démo Cassandra Hot Partition + TRACING + CAP")
    parser.add_argument("--rows", type=int, default=800)
    args = parser.parse_args()

    settings = get_settings()
    cluster, session = connect_cassandra(settings)

    console.print(Panel.fit(
        "[bold cyan]DÉMO 02 — Apache Cassandra : Hot Partition, Salt Bucket & TRACING ON[/bold cyan]",
        border_style="cyan",
    ))

    try:
        hot_merchant = f"MRC-HOT-{uuid.uuid4().hex[:6]}"
        ym = "2026-12"
        now_dt = datetime.now(UTC).replace(tzinfo=None)

        stmt_unb = session.prepare(
            """
            INSERT INTO transactions_by_merchant_unbucketed
            (merchant_id, year_month, tx_ts, tx_id, account_id, amount, currency, channel)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """
        )
        stmt_bkt = session.prepare(
            """
            INSERT INTO transactions_by_merchant_bucket
            (merchant_id, year_month, salt_bucket, tx_ts, tx_id, account_id, customer_id,
             merchant_category, device_id, ip_address, amount, currency, channel, country)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """
        )

        console.print(f"[bold]1. Injection de {args.rows} transactions sur l'hyper-commerçant {hot_merchant}...[/bold]")
        unb_args = []
        bkt_args = []
        for i in range(args.rows):
            tid = uuid.uuid4()
            b = compute_salt_bucket(str(tid), settings.cassandra_salt_buckets)
            acc = f"ACC-{i:06d}"
            amt = Decimal("42.50")
            unb_args.append((hot_merchant, ym, now_dt, tid, acc, amt, "EUR", "CARD"))
            bkt_args.append((hot_merchant, ym, b, now_dt, tid, acc, "CUST-0", "ECOMMERCE", "DEV-0", "1.2.3.4", amt, "EUR", "CARD", "FR"))

        execute_concurrent_with_args(session, stmt_unb, unb_args, concurrency=32)
        execute_concurrent_with_args(session, stmt_bkt, bkt_args, concurrency=32)

        # Comptage par partition
        unb_cnt = session.execute(
            "SELECT count(*) AS c FROM transactions_by_merchant_unbucketed WHERE merchant_id=%s AND year_month=%s",
            (hot_merchant, ym),
        ).one().c

        tbl = Table(title="Distribution des partitions (Sans vs Avec salt_bucket)")
        tbl.add_column("Table / Partition")
        tbl.add_column("Lignes", justify="right")
        tbl.add_column("Part du trafic", justify="right")
        tbl.add_row(f"unbucketed: ({hot_merchant}, {ym})", f"[red]{unb_cnt}[/red]", "[red]100.0% (HOT)[/red]")
        for b in range(settings.cassandra_salt_buckets):
            c = session.execute(
                "SELECT count(*) AS c FROM transactions_by_merchant_bucket WHERE merchant_id=%s AND year_month=%s AND salt_bucket=%s",
                (hot_merchant, ym, b),
            ).one().c
            pct = 100.0 * c / max(1, args.rows)
            tbl.add_row(f"bucketed:   ({hot_merchant}, {ym}, bucket={b})", f"[green]{c}[/green]", f"{pct:.1f}%")
        console.print(tbl)

        # TRACING ON
        console.print("\n[bold]2. Capture TRACING ON (nœud coordinateur, memtable / SSTable) :[/bold]")
        q = SimpleStatement(
            "SELECT tx_id, amount FROM transactions_by_merchant_bucket WHERE merchant_id=%s AND year_month=%s AND salt_bucket=%s LIMIT 5",
            consistency_level=ConsistencyLevel.ONE,
        )
        res = session.execute(q, (hot_merchant, ym, 0), trace=True)
        _ = list(res)
        trace = res.get_query_trace()
        if trace:
            tr_tbl = Table(title=f"Trace CQL (coordinateur={trace.coordinator}, durée={trace.duration})")
            tr_tbl.add_column("Temps (µs)", justify="right")
            tr_tbl.add_column("Source")
            tr_tbl.add_column("Activité")
            for ev in trace.events[:12]:
                tr_tbl.add_row(str(ev.source_elapsed), str(ev.source), str(ev.description))
            console.print(tr_tbl)

        # État CAP / Tunable Consistency
        nodes = cluster.metadata.all_hosts()
        console.print(f"\n[bold]3. Cluster actif : {len(nodes)} nœud(s)[/bold]")
        for lvl_name, lvl in [("ONE", ConsistencyLevel.ONE), ("LOCAL_QUORUM", ConsistencyLevel.LOCAL_QUORUM), ("ALL", ConsistencyLevel.ALL)]:
            s = SimpleStatement(
                "SELECT tx_id FROM transactions_by_merchant_bucket WHERE merchant_id=%s AND year_month=%s AND salt_bucket=0 LIMIT 1",
                consistency_level=lvl,
            )
            t0 = time.perf_counter()
            try:
                list(session.execute(s, (hot_merchant, ym)))
                console.print(f"  [green]✓[/green] {lvl_name:12s} → OK ({(time.perf_counter()-t0)*1000:.2f} ms)")
            except Exception as exc:
                console.print(f"  [red]✗[/red] {lvl_name:12s} → {type(exc).__name__}: {exc}")

        if len(nodes) == 1:
            console.print(
                "[yellow]Astuce soutenance CAP : lancez .\\scripts\\up.ps1 -Mode cluster puis "
                "python -m benchmarks.bench_05_cassandra_cap --with-node-failure pour tester ONE/LOCAL_QUORUM/ALL "
                "avec 1 nœud arrêté.[/yellow]"
            )
    finally:
        cluster.shutdown()


if __name__ == "__main__":
    main()
