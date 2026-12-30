"""Moniteur CLI temps réel (orienté ingénierie DB : clusters, lag, mémoire, alertes)."""

from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from rich.console import Console
from rich.layout import Layout
from rich.live import Live
from rich.panel import Panel
from rich.table import Table

from src.config.settings import get_settings
from src.monitoring.health import check_all, get_consumer_lag

console = Console()


def build_view() -> Layout:
    settings = get_settings()
    health = check_all(settings)

    engines_tbl = Table(title="Santé des moteurs NoSQL & Redpanda", expand=True)
    engines_tbl.add_column("Moteur")
    engines_tbl.add_column("État")
    engines_tbl.add_column("Latence", justify="right")
    engines_tbl.add_column("Détails clés")

    rp = health["redpanda"]
    engines_tbl.add_row(
        "Redpanda",
        "[green]UP[/green]" if rp["ok"] else "[red]DOWN[/red]",
        f"{rp.get('latency_ms', '-')} ms",
        f"brokers={rp.get('brokers', 0)} topics={len(rp.get('topics', []))}",
    )
    cs = health["cassandra"]
    engines_tbl.add_row(
        "Cassandra 5.0",
        "[green]UP[/green]" if cs["ok"] else "[red]DOWN[/red]",
        f"{cs.get('latency_ms', '-')} ms",
        f"nodes={len(cs.get('nodes', []))} v={cs.get('version', '?')}",
    )
    rd = health["redis"]
    engines_tbl.add_row(
        "Redis 8",
        "[green]UP[/green]" if rd["ok"] else "[red]DOWN[/red]",
        f"{rd.get('latency_ms', '-')} ms",
        f"mem={rd.get('used_memory_human', '?')}/{rd.get('maxmemory_human', '?')} policy={rd.get('policy', '?')} evicted={rd.get('evicted_keys', 0)}",
    )
    nj = health["neo4j"]
    engines_tbl.add_row(
        "Neo4j 5.26",
        "[green]UP[/green]" if nj["ok"] else "[red]DOWN[/red]",
        f"{nj.get('latency_ms', '-')} ms",
        f"nodes={nj.get('nodes', 0)} rels={nj.get('relationships', 0)}",
    )
    mg = health["mongodb"]
    engines_tbl.add_row(
        "MongoDB (rs0)",
        "[green]UP[/green]" if mg["ok"] else "[red]DOWN[/red]",
        f"{mg.get('latency_ms', '-')} ms",
        f"customers={mg.get('customers', 0)} alerts={mg.get('alerts', 0)} mode={mg.get('mode', '?')}",
    )

    rs_tbl = Table(title="MongoDB Replica Set (rs0)", expand=True)
    rs_tbl.add_column("Membre")
    rs_tbl.add_column("Rôle")
    rs_tbl.add_column("Santé")
    for m in mg.get("replica_set", {}).get("members", []):
        st = m.get("stateStr", "?")
        col = "green bold" if st == "PRIMARY" else "cyan"
        rs_tbl.add_row(m.get("name", "?"), f"[{col}]{st}[/{col}]", "UP" if m.get("health") == 1 else "DOWN")

    lag_tbl = Table(title="Lag Redpanda (messages non consommés)", expand=True)
    lag_tbl.add_column("Consumer Group")
    lag_tbl.add_column("Topic")
    lag_tbl.add_column("Lag", justify="right")
    for grp, tp in [
        ("cassandra-writer", settings.topic_raw),
        ("redis-velocity-writer", settings.topic_raw),
        ("neo4j-graph-writer", settings.topic_raw),
        ("scoring-engine", settings.topic_raw),
        ("mongo-alerts-writer", settings.topic_alerts),
    ]:
        lag = get_consumer_lag(settings, grp, tp)
        lag_tbl.add_row(grp, tp, str(lag) if lag is not None else "n/a")

    layout = Layout()
    layout.split_column(
        Layout(Panel.fit(f"[bold cyan]Fraud NoSQL Polyglot Monitor[/bold cyan] — {time.strftime('%H:%M:%S')}"), size=3),
        Layout(engines_tbl, ratio=2),
        Layout(name="bottom", ratio=1),
    )
    layout["bottom"].split_row(Layout(rs_tbl), Layout(lag_tbl))
    return layout


def main() -> None:
    parser = argparse.ArgumentParser(description="Moniteur CLI temps réel")
    parser.add_argument("--once", action="store_true", help="Affiche un snapshot unique et quitte")
    parser.add_argument("--interval", type=float, default=3.0)
    args = parser.parse_args()

    if args.once:
        console.print(build_view())
        return

    with Live(build_view(), refresh_per_second=1, screen=False) as live:
        try:
            while True:
                time.sleep(args.interval)
                live.update(build_view())
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()
