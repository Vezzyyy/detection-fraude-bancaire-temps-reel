"""Démo 04 — MongoDB : Validation $jsonSchema stricte et explain('executionStats') ESR / partiel."""

from __future__ import annotations

import sys
import uuid
from datetime import UTC, datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pymongo.errors import WriteError
from rich.console import Console
from rich.panel import Panel
from rich.table import Table

from benchmarks.bench_04_mongo_indexing import run_benchmark as run_idx_bench
from src.common.mongo_client import MongoReplicaRouter
from src.config.settings import get_settings

console = Console()


def main() -> None:
    settings = get_settings()
    router = MongoReplicaRouter(settings)

    console.print(Panel.fit(
        "[bold cyan]DÉMO 04 — MongoDB : Validation $jsonSchema & Indexation ESR / Partiel[/bold cyan]",
        border_style="cyan",
    ))

    try:
        # 1. Rejet $jsonSchema au niveau moteur
        console.print("[bold]1. Tentative d'insertion d'une alerte INVALIDE (risk_score=142, status='BOGUS')...[/bold]")
        bad_doc = {
            "alert_id": f"BAD-{uuid.uuid4().hex[:6]}",
            "tx_id": str(uuid.uuid4()),
            "customer_id": "CUST-00001",
            "account_id": "ACC-000001",
            "risk_score": 142,
            "severity": "ULTRA",
            "status": "BOGUS",
            "triggered_rules": [],
            "transaction_snapshot": {},
            "evidence": {},
            "status_history": [],
            "created_at": datetime.now(UTC),
            "updated_at": datetime.now(UTC),
        }
        try:
            router.execute_with_failover(lambda db: db["fraud_alerts"].insert_one(bad_doc))
            console.print("[red]ERREUR : le document invalide aurait dû être rejeté.[/red]")
        except WriteError as exc:
            console.print(f"[green]✓ Rejeté nativement par MongoDB ($jsonSchema) :[/green] code={exc.code}")
    finally:
        router.close()

    # 2. Comparaison explain("executionStats") avant/après ESR & index partiel
    console.print("\n[bold]2. Benchmark explain('executionStats') sur 15 000 alertes (5% OPEN)...[/bold]")
    res = run_idx_bench(settings, doc_count=15_000)
    tbl = Table(title="Plans d'exécution MongoDB (limit 25, status='OPEN', risk_score>=75)")
    tbl.add_column("Stratégie")
    tbl.add_column("Plan")
    tbl.add_column("Docs examinés", justify="right")
    tbl.add_column("Retournés", justify="right")
    tbl.add_column("Temps (ms)", justify="right")
    tbl.add_column("Taille index (Ko)", justify="right")

    for label, key in [
        ("Sans index", "no_index"),
        ("Index composé ESR", "esr_index"),
        ("Index partiel OPEN", "partial_index"),
    ]:
        d = res[key]
        tbl.add_row(
            label,
            d["stage"],
            str(d["total_docs_examined"]),
            str(d["n_returned"]),
            f"{d['execution_time_ms']:.1f}",
            f"{d['index_size_kb']:.1f}",
        )
    console.print(tbl)


if __name__ == "__main__":
    main()
