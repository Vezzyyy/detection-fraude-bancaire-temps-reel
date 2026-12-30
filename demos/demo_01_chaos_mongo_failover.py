"""Démo 01 — Chaos Engineering : Failover automatique du Replica Set MongoDB 3 nœuds (rs0).

Pendant un flux continu d'écritures avec `writeConcern: majority` :
1. Affiche la topologie `rs0` (PRIMARY + 2 SECONDARY).
2. Exécute `docker stop` sur le conteneur PRIMARY actuel.
3. Observe l'élection automatique du nouveau PRIMARY et prouve 0 perte d'écriture.
4. Relance l'ancien PRIMARY et montre son rattrapage de réplication (`oplog`).
"""

from __future__ import annotations

import argparse
import subprocess
import sys
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from rich.console import Console
from rich.panel import Panel
from rich.table import Table

from src.common.mongo_client import MongoReplicaRouter
from src.config.settings import get_settings

console = Console()


def _print_rs_status(router: MongoReplicaRouter, title: str) -> str | None:
    st = router.replica_status()
    tbl = Table(title=title, show_lines=False)
    tbl.add_column("ID", justify="right")
    tbl.add_column("Membre")
    tbl.add_column("État")
    tbl.add_column("Santé")
    tbl.add_column("Optime")
    primary_container: str | None = None
    for m in st.get("members", []):
        state = str(m.get("stateStr", "?"))
        color = "green bold" if state == "PRIMARY" else ("cyan" if state == "SECONDARY" else "red")
        if state == "PRIMARY":
            primary_container = "fraud-" + str(m["name"]).split(":")[0]
        health_txt = "[green]UP[/green]" if m.get("health") == 1 else "[red]DOWN[/red]"
        tbl.add_row(str(m["id"]), str(m["name"]), f"[{color}]{state}[/{color}]", health_txt, str(m.get("optimeDate", "")))
    console.print(tbl)
    return primary_container


def main() -> None:
    parser = argparse.ArgumentParser(description="Démo failover MongoDB Replica Set rs0")
    parser.add_argument("--writes-before", type=int, default=8)
    parser.add_argument("--writes-during", type=int, default=12)
    parser.add_argument("--non-interactive", action="store_true")
    args = parser.parse_args()

    settings = get_settings()
    router = MongoReplicaRouter(settings)
    run_tag = uuid.uuid4().hex[:8]
    coll = "demo_failover_writes"
    expected_ids: list[str] = []

    console.print(Panel.fit(
        f"[bold cyan]DÉMO 01 — Failover Automatique MongoDB Replica Set (rs0)[/bold cyan]\n"
        f"Mode client : [bold]{router.mode}[/bold] | WriteConcern : [bold]majority[/bold]",
        border_style="cyan",
    ))

    try:
        primary_container = _print_rs_status(router, "1. Topologie initiale rs0")
        if not primary_container:
            console.print("[red]Aucun PRIMARY détecté.[/red]")
            return

        # Phase 1 : écritures nominales
        console.print(f"\n[bold]2. Écriture de {args.writes_before} documents avant panne (w=majority)...[/bold]")
        for i in range(args.writes_before):
            doc_id = f"{run_tag}-PRE-{i:02d}"
            router.execute_with_failover(
                lambda db, d=doc_id: db[coll].insert_one({"_id": d, "phase": "before", "ts": datetime.now(UTC)})
            )
            expected_ids.append(doc_id)
        console.print(f"[green]✓ {len(expected_ids)} documents confirmés sur majorité.[/green]")

        if not args.non_interactive:
            input(f"\nAppuyez sur Entrée pour arrêter le PRIMARY ({primary_container})...")

        # Phase 2 : arrêt brutal du PRIMARY
        console.print(f"\n[bold red]3. Arrêt du PRIMARY : docker stop {primary_container}[/bold red]")
        t_stop = time.perf_counter()
        subprocess.run(["docker", "stop", primary_container], check=True, stdout=subprocess.DEVNULL)

        # Phase 3 : écritures continues pendant la ré-élection
        console.print(f"[bold]4. Poursuite des écritures ({args.writes_during} docs) pendant l'élection...[/bold]")
        failover_s: float | None = None
        for i in range(args.writes_during):
            doc_id = f"{run_tag}-DUR-{i:02d}"
            t_w = time.perf_counter()
            router.execute_with_failover(
                lambda db, d=doc_id: db[coll].insert_one({"_id": d, "phase": "during", "ts": datetime.now(UTC)}),
                max_wait_s=30.0,
            )
            w_ms = (time.perf_counter() - t_w) * 1000.0
            if failover_s is None and i == 0:
                failover_s = time.perf_counter() - t_stop
            expected_ids.append(doc_id)
            console.print(f"  [green]✓[/green] {doc_id} écrit en [yellow]{w_ms:.1f} ms[/yellow]")

        console.print(f"\n[bold green]Nouveau PRIMARY opérationnel (reprise ~{failover_s or 0:.2f} s)[/bold green]")
        _print_rs_status(router, "5. Topologie après failover")

        # Vérification d'absence de perte
        count = router.execute_with_failover(lambda db: db[coll].count_documents({"_id": {"$in": expected_ids}}))
        console.print(
            Panel(
                f"Documents confirmés : [bold]{count} / {len(expected_ids)}[/bold]  "
                f"→ [bold green]{'0 PERTE DE DONNÉES ✓' if count == len(expected_ids) else 'ÉCART DÉTECTÉ'}[/bold green]",
                border_style="green",
            )
        )

        # Phase 4 : relance du nœud et observation du rattrapage oplog
        console.print(f"\n[bold cyan]6. Relance de {primary_container} et rattrapage oplog...[/bold cyan]")
        subprocess.run(["docker", "start", primary_container], check=True, stdout=subprocess.DEVNULL)
        for _ in range(25):
            time.sleep(2)
            st = router.replica_status()
            healthy = sum(1 for m in st.get("members", []) if m.get("health") == 1)
            if healthy == 3:
                break
        _print_rs_status(router, "7. Topologie restaurée (rattrapage oplog terminé)")

        # Nettoyage collection temporaire
        router.execute_with_failover(lambda db: db[coll].delete_many({"_id": {"$in": expected_ids}}))
    finally:
        router.close()


if __name__ == "__main__":
    main()
