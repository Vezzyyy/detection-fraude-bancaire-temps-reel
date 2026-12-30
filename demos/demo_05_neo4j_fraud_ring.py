"""Démo 05 — Neo4j : Injection & détection live d'un anneau circulaire + PROFILE db hits."""

from __future__ import annotations

import sys
import time
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from rich.console import Console
from rich.panel import Panel
from rich.table import Table

from src.common.neo4j_client import connect_neo4j
from src.config.settings import get_settings
from src.scoring.neo4j_queries import (
    CYPHER_CIRCULAR_RING,
    detect_circular_ring,
    detect_mule_sharing,
    extract_profile_db_hits,
)

console = Console()


def main() -> None:
    settings = get_settings()
    driver = connect_neo4j(settings)
    tag = uuid.uuid4().hex[:6]
    accs = [f"RING-{tag}-{i}" for i in range(4)]
    dev = f"MULE-DEV-{tag}"
    ip = f"185.220.77.{uuid.uuid4().int % 200 + 1}"
    now_ms = int(time.time() * 1000)

    console.print(Panel.fit(
        "[bold cyan]DÉMO 05 — Neo4j : Anneau de fraude circulaire, Mules & PROFILE Cypher[/bold cyan]",
        border_style="cyan",
    ))

    try:
        with driver.session() as session:
            # Injection de l'anneau A -> B -> C -> D -> A (layering -3% par saut)
            amt = 5000.0
            for i in range(4):
                src, dst = accs[i], accs[(i + 1) % 4]
                session.run(
                    """
                    MERGE (a:Account {account_id: $src}) SET a.status = 'ACTIVE'
                    MERGE (b:Account {account_id: $dst}) SET b.status = 'ACTIVE'
                    MERGE (d:Device {device_id: $dev})
                    MERGE (ip:IP {address: $ip}) SET ip.is_proxy = true, ip.country = 'NL'
                    MERGE (a)-[:USED_DEVICE {last_seen: $ts, count: 1}]->(d)
                    MERGE (a)-[:CONNECTED_FROM {last_seen: $ts, count: 1}]->(ip)
                    CREATE (a)-[:TRANSFERRED {tx_id: $tid, amount: $amt, ts: $ts}]->(b)
                    """,
                    src=src, dst=dst, dev=dev, ip=ip,
                    tid=str(uuid.uuid4()), amt=round(amt, 2), ts=now_ms + i * 60_000,
                ).consume()
                amt *= 0.97

            t0 = time.perf_counter()
            ring = detect_circular_ring(session, accs[-1], now_ms + 240_000, 3_600_000)
            lat_ms = (time.perf_counter() - t0) * 1000.0
            mule = detect_mule_sharing(session, dev, ip, now_ms + 240_000)

            console.print(f"[bold green]✓ Anneau détecté en {lat_ms:.2f} ms :[/bold green] {' -> '.join(ring['ring_accounts'])}")
            console.print(f"  Montants (layering) : {ring['ring_amounts']}")
            console.print(f"[bold green]✓ Réseau de mules détecté :[/bold green] device partagé par {mule['dev_account_count']} comptes | IP proxy={mule['is_proxy_ip']}")

            # PROFILE Cypher
            res = session.run(
                "PROFILE " + CYPHER_CIRCULAR_RING,
                account_id=accs[-1],
                min_ts=now_ms - 3_600_000,
                max_ts=now_ms + 300_000,
            )
            _ = res.data()
            summary = res.consume()
            prof = extract_profile_db_hits(summary.profile)

            tbl = Table(title="PROFILE Cypher (index-free adjacency)")
            tbl.add_column("Métrique")
            tbl.add_column("Valeur", justify="right")
            tbl.add_row("Total dbHits", str(prof["total_db_hits"]))
            tbl.add_row("Total rows", str(prof["total_rows"]))
            tbl.add_row("Temps résultat (ms)", str(summary.result_available_after))
            tbl.add_row("Opérateurs", " -> ".join(prof["operators"][:6]))
            console.print(tbl)
    finally:
        with driver.session() as session:
            session.run(
                "MATCH (n) WHERE n.account_id IN $accs OR n.device_id = $dev OR n.address = $ip DETACH DELETE n",
                accs=accs, dev=dev, ip=ip,
            ).consume()
        driver.close()


if __name__ == "__main__":
    main()
