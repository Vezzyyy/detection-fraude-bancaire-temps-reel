"""Orchestrateur global de la suite de benchmarks + génération du rapport Markdown."""

from __future__ import annotations

import argparse
import json
from datetime import UTC, datetime
from typing import Any

from benchmarks.bench_01_graph_vs_sql import run_benchmark as run_b1
from benchmarks.bench_02_write_throughput import run_benchmark as run_b2
from benchmarks.bench_03_velocity_window import run_benchmark as run_b3
from benchmarks.bench_04_mongo_indexing import run_benchmark as run_b4
from benchmarks.bench_05_cassandra_cap import run_benchmark as run_b5
from benchmarks.bench_06_detection_quality import run_benchmark as run_b6
from benchmarks.utils import ensure_dirs, save_json
from src.config.settings import get_settings


def write_markdown_summary(summary: dict[str, Any]) -> None:
    rdir, _ = ensure_dirs()
    lines = [
        "# Rapport de Benchmarks (Résultats réellement mesurés)",
        "",
        f"- **Date (UTC)** : `{summary['executed_at']}`",
        f"- **Échelle** : `{summary['scale']}`",
        "",
    ]

    if "b1_graph_vs_sql" in summary:
        lines += [
            "## 1. Multi-sauts : Neo4j (Cypher) vs PostgreSQL (CTE récursive)",
            "",
            "| Sauts | Neo4j p50 (ms) | Neo4j p95 (ms) | PG p50 (ms) | PG p95 (ms) | Speedup p95 | Écarts |",
            "| ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
        ]
        for h, d in summary["b1_graph_vs_sql"]["depths"].items():
            lines.append(
                f"| {h} | {d['neo4j']['p50_ms']} | {d['neo4j']['p95_ms']} | "
                f"{d['postgres']['p50_ms']} | {d['postgres']['p95_ms']} | "
                f"**{d['speedup_p95']}×** | {d['mismatches']} |"
            )
        lines.append("")

    if "b2_write_throughput" in summary:
        b2 = summary["b2_write_throughput"]
        lines += [
            "## 2. Débit d'écriture massif : Cassandra vs PostgreSQL",
            "",
            "| Moteur | Transactions | Temps (s) | Débit (tx/s) | Batch p95 (ms) | Disque (Mo) |",
            "| :--- | ---: | ---: | ---: | ---: | ---: |",
            f"| Cassandra 5.0 | {b2['tx_count']} | {b2['cassandra']['elapsed_s']} | **{b2['cassandra']['tx_per_s']}** | {b2['cassandra']['batch_latency']['p95_ms']} | {b2['cassandra']['disk_mb']} |",
            f"| PostgreSQL 17 | {b2['tx_count']} | {b2['postgres']['elapsed_s']} | {b2['postgres']['tx_per_s']} | {b2['postgres']['batch_latency']['p95_ms']} | {b2['postgres']['disk_mb']} |",
            "",
        ]

    if "b3_velocity_window" in summary:
        b3 = summary["b3_velocity_window"]
        lines += [
            "## 3. Fenêtre glissante vélocité : Redis vs Cassandra vs PostgreSQL",
            "",
            "| Moteur | p50 (ms) | p95 (ms) | p99 (ms) |",
            "| :--- | ---: | ---: | ---: |",
            f"| Redis (ZSET + Lua) | **{b3['redis_lua']['p50_ms']}** | **{b3['redis_lua']['p95_ms']}** | **{b3['redis_lua']['p99_ms']}** |",
            f"| Cassandra (range) | {b3['cassandra_range']['p50_ms']} | {b3['cassandra_range']['p95_ms']} | {b3['cassandra_range']['p99_ms']} |",
            f"| PostgreSQL (B-Tree) | {b3['postgres_btree']['p50_ms']} | {b3['postgres_btree']['p95_ms']} | {b3['postgres_btree']['p99_ms']} |",
            "",
        ]

    if "b4_mongo_indexing" in summary:
        b4 = summary["b4_mongo_indexing"]
        lines += [
            "## 4. Impact de l'indexation MongoDB (`explain(\"executionStats\")`)",
            "",
            "| Stratégie | Plan | Docs examinés | Retournés | Temps (ms) | Taille index (Ko) |",
            "| :--- | :--- | ---: | ---: | ---: | ---: |",
            f"| Sans index | `{b4['no_index']['stage']}` | {b4['no_index']['total_docs_examined']} | {b4['no_index']['n_returned']} | {b4['no_index']['execution_time_ms']} | 0 |",
            f"| Index ESR | `{b4['esr_index']['stage']}` | {b4['esr_index']['total_docs_examined']} | {b4['esr_index']['n_returned']} | {b4['esr_index']['execution_time_ms']} | {b4['esr_index']['index_size_kb']} |",
            f"| Index partiel `OPEN` | `{b4['partial_index']['stage']}` | {b4['partial_index']['total_docs_examined']} | {b4['partial_index']['n_returned']} | {b4['partial_index']['execution_time_ms']} | {b4['partial_index']['index_size_kb']} |",
            "",
        ]

    if "b5_cassandra_cap" in summary:
        b5 = summary["b5_cassandra_cap"]
        lines += [
            f"## 5. Cassandra Tunable Consistency ({b5['cluster_nodes']} nœud(s))",
            "",
            "| Cohérence | Écriture OK % | Écriture p95 (ms) | Lecture OK % | Lecture p95 (ms) |",
            "| :--- | ---: | ---: | ---: | ---: |",
        ]
        for lvl in ("ONE", "LOCAL_QUORUM", "ALL"):
            d = b5["nominal"][lvl]
            lines.append(
                f"| `{lvl}` | {d['write_success_pct']}% | {d['write_latency']['p95_ms']} | "
                f"{d['read_success_pct']}% | {d['read_latency']['p95_ms']} |"
            )
        lines.append("")

    if "b6_detection_quality" in summary:
        b6 = summary["b6_detection_quality"]
        lines += [
            "## 6. Qualité de détection & latence de scoring",
            "",
            f"- **Précision** : `{b6['precision']}` | **Rappel** : `{b6['recall']}` | **F1** : `{b6['f1']}`",
            f"- **Latence scoring** : p50=`{b6['scoring_latency']['p50_ms']} ms`, p95=`{b6['scoring_latency']['p95_ms']} ms`",
            "",
            "| Scénario | Total | Détectés | Taux (%) |",
            "| :--- | ---: | ---: | ---: |",
        ]
        for sc, st in b6["per_scenario"].items():
            lines.append(f"| `{sc}` | {st['total']} | {st['detected']} | {st['detection_rate_pct']}% |")
        lines.append("")

    (rdir / "summary.md").write_text("\n".join(lines), encoding="utf-8")


def main() -> None:
    parser = argparse.ArgumentParser(description="Suite complète de benchmarks")
    parser.add_argument("--scale", default="small")
    parser.add_argument("--write-limit", type=int, default=5000)
    parser.add_argument("--mongo-docs", type=int, default=20_000)
    parser.add_argument("--predictions", type=str, default=None)
    args = parser.parse_args()

    settings = get_settings()
    tx_file = settings.data_dir / args.scale / "transactions.jsonl"
    gt_file = settings.data_dir / args.scale / "ground_truth.jsonl"
    pred_file = settings.data_dir / args.scale / (args.predictions or "predictions_val.jsonl")

    summary: dict[str, Any] = {
        "executed_at": datetime.now(UTC).isoformat(),
        "scale": args.scale,
    }
    summary["b1_graph_vs_sql"] = run_b1(settings, sample_accounts=20, repeats=2)
    summary["b2_write_throughput"] = run_b2(settings, tx_file, limit=args.write_limit)
    summary["b3_velocity_window"] = run_b3(settings, sample_queries=100)
    summary["b4_mongo_indexing"] = run_b4(settings, doc_count=args.mongo_docs)
    summary["b5_cassandra_cap"] = run_b5(settings, ops=40)
    if pred_file.exists():
        summary["b6_detection_quality"] = run_b6(gt_file, pred_file)

    save_json("summary", summary)
    write_markdown_summary(summary)
    print(json.dumps({"status": "ok", "results_dir": "benchmarks/results"}, indent=2))


if __name__ == "__main__":
    main()
