"""Benchmark 4 : Impact de l'indexation MongoDB (COLLSCAN vs ESR vs Index partiel).

Crée une collection temporaire `bench_alerts_idx` (20 000 documents réalistes),
mesure `.explain("executionStats")` dans les 3 configurations puis la nettoie.
"""

from __future__ import annotations

import argparse
import json
import random
from datetime import UTC, datetime, timedelta
from typing import Any

from benchmarks.utils import save_bar_chart, save_csv, save_json
from src.common.mongo_client import MongoReplicaRouter
from src.config.settings import Settings, get_settings


def _extract_winning_stage(plan: dict[str, Any]) -> str:
    node = plan.get("queryPlanner", {}).get("winningPlan", {})
    stages: list[str] = []
    while isinstance(node, dict):
        st = node.get("stage")
        if st:
            stages.append(st)
        if "inputStage" in node:
            node = node["inputStage"]
        elif "inputStages" in node and node["inputStages"]:
            node = node["inputStages"][0]
        else:
            break
    return " -> ".join(stages)


def _run_explain(db: Any, coll_name: str, query: dict[str, Any], sort: list[tuple[str, int]]) -> dict[str, Any]:
    cmd = {
        "explain": {
            "find": coll_name,
            "filter": query,
            "sort": dict(sort),
            "limit": 25,
        },
        "verbosity": "executionStats",
    }
    res = db.command(cmd)
    es = res.get("executionStats", {})
    return {
        "stage": _extract_winning_stage(res),
        "n_returned": int(es.get("nReturned", 0)),
        "total_docs_examined": int(es.get("totalDocsExamined", 0)),
        "total_keys_examined": int(es.get("totalKeysExamined", 0)),
        "execution_time_ms": float(es.get("executionTimeMillis", 0.0)),
    }


def run_benchmark(settings: Settings, doc_count: int = 20_000) -> dict[str, Any]:
    router = MongoReplicaRouter(settings)
    coll_name = "bench_alerts_idx"
    rng = random.Random(42)
    now = datetime.now(UTC)

    query = {"status": "OPEN", "risk_score": {"$gte": 75.0}}
    sort = [("risk_score", -1), ("created_at", -1)]

    try:
        def _run_all(db: Any) -> dict[str, Any]:
            db[coll_name].drop()
            docs = []
            # 95% d'alertes historiques closes, 5% OPEN → idéal pour démontrer l'index partiel !
            for i in range(doc_count):
                status = "OPEN" if rng.random() < 0.05 else rng.choice(["CONFIRMED_FRAUD", "FALSE_POSITIVE", "INVESTIGATING"])
                docs.append(
                    {
                        "alert_id": f"BENCH-{i:06d}",
                        "status": status,
                        "risk_score": round(rng.uniform(50.0, 100.0), 1),
                        "created_at": now - timedelta(minutes=rng.randint(1, 30_000)),
                    }
                )
            for j in range(0, len(docs), 2000):
                db[coll_name].insert_many(docs[j : j + 2000], ordered=False)

            # 1. Sans index (COLLSCAN)
            no_idx = _run_explain(db, coll_name, query, sort)

            # 2. Index composé ESR : { status: 1, risk_score: -1, created_at: -1 }
            db[coll_name].create_index(
                [("status", 1), ("risk_score", -1), ("created_at", -1)],
                name="ix_esr",
            )
            esr_idx = _run_explain(db, coll_name, query, sort)
            stats_esr = db.command("collStats", coll_name).get("indexSizes", {}).get("ix_esr", 0)

            # 3. Index partiel uniquement pour la file OPEN
            db[coll_name].drop_index("ix_esr")
            db[coll_name].create_index(
                [("risk_score", -1), ("created_at", -1)],
                name="ix_partial_open",
                partialFilterExpression={"status": "OPEN"},
            )
            partial_idx = _run_explain(db, coll_name, query, sort)
            stats_partial = db.command("collStats", coll_name).get("indexSizes", {}).get("ix_partial_open", 0)

            db[coll_name].drop()
            return {
                "benchmark": "mongo_index_explain",
                "doc_count": doc_count,
                "open_ratio_pct": 5.0,
                "no_index": {**no_idx, "index_size_kb": 0.0},
                "esr_index": {**esr_idx, "index_size_kb": round(stats_esr / 1024.0, 2)},
                "partial_index": {**partial_idx, "index_size_kb": round(stats_partial / 1024.0, 2)},
            }

        results = router.execute_with_failover(_run_all)
    finally:
        router.close()

    save_json("04_mongo_indexing", results)
    save_csv(
        "04_mongo_indexing",
        [
            {"mode": "no_index", **results["no_index"]},
            {"mode": "esr_index", **results["esr_index"]},
            {"mode": "partial_index", **results["partial_index"]},
        ],
    )
    save_bar_chart(
        "04_mongo_indexing_docs.png",
        f"MongoDB explain() : Documents examinés ({doc_count} alertes, 5% OPEN)",
        "Stratégie d'indexation",
        "Documents examinés (totalDocsExamined)",
        ["Sans index (COLLSCAN)", "Index composé ESR", "Index partiel OPEN"],
        {
            "docs examinés": [
                results["no_index"]["total_docs_examined"],
                results["esr_index"]["total_docs_examined"],
                results["partial_index"]["total_docs_examined"],
            ]
        },
        log_scale=True,
    )
    return results


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--docs", type=int, default=20_000)
    args = parser.parse_args()
    print(json.dumps(run_benchmark(get_settings(), args.docs), indent=2))


if __name__ == "__main__":
    main()
