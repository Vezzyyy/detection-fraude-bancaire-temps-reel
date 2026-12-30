"""Benchmark 1 : Multi-sauts Graphe (Neo4j Cypher) vs Relationnel (PostgreSQL CTE / JOIN).

Mesure p50, p95, p99 en ms pour profondeur 2, 3 et 4 sauts et vérifie que le nombre
de comptes distincts retournés est IDENTIQUE entre Neo4j et PostgreSQL.
"""

from __future__ import annotations

import argparse
import time
from typing import Any

from benchmarks.utils import save_bar_chart, save_csv, save_json
from src.common.metrics import percentiles
from src.common.neo4j_client import connect_neo4j
from src.common.postgres_client import connect_postgres
from src.config.settings import Settings, get_settings

NEO4J_MULTIHOP_QUERIES = {
    2: """
        MATCH (a:Account {account_id: $acc})-[:TRANSFERRED*2]->(peer:Account)
        WHERE peer.account_id <> $acc
        RETURN count(DISTINCT peer.account_id) AS cnt
    """,
    3: """
        MATCH (a:Account {account_id: $acc})-[:TRANSFERRED*3]->(peer:Account)
        WHERE peer.account_id <> $acc
        RETURN count(DISTINCT peer.account_id) AS cnt
    """,
    4: """
        MATCH (a:Account {account_id: $acc})-[:TRANSFERRED*4]->(peer:Account)
        WHERE peer.account_id <> $acc
        RETURN count(DISTINCT peer.account_id) AS cnt
    """,
}

# Requête SQL équivalente (chemins simples de longueur exacte `hops` via CTE récursive)
# Note : on reproduit la sémantique de parcours d'arêtes distinctes (relationship-isomorphic)
# sur les transferts uniquement afin de garantir des résultats comparables.
PG_MULTIHOP_CTE = """
WITH RECURSIVE walk AS (
    SELECT t.counterparty_account_id AS curr_acc,
           1 AS depth,
           ARRAY[t.tx_id] AS visited_tx
    FROM transactions t
    WHERE t.account_id = %s
      AND t.counterparty_account_id IS NOT NULL
    UNION ALL
    SELECT t.counterparty_account_id AS curr_acc,
           w.depth + 1 AS depth,
           w.visited_tx || t.tx_id
    FROM walk w
    JOIN transactions t ON t.account_id = w.curr_acc
    WHERE w.depth < %s
      AND t.counterparty_account_id IS NOT NULL
      AND NOT (t.tx_id = ANY(w.visited_tx))
)
SELECT COUNT(DISTINCT curr_acc)
FROM walk
WHERE depth = %s AND curr_acc <> %s
"""


def run_benchmark(settings: Settings, sample_accounts: int = 20, repeats: int = 2) -> dict[str, Any]:
    neo_driver = connect_neo4j(settings)
    pg_conn = connect_postgres(settings, autocommit=True)
    rows: list[dict[str, Any]] = []
    results: dict[str, Any] = {"benchmark": "graph_vs_sql_multihop", "depths": {}}

    try:
        with neo_driver.session() as ns:
            # Choisir des comptes qui effectuent des transferts (riches en chemins)
            acc_recs = ns.run(
                """
                MATCH (a:Account)-[:TRANSFERRED]->()
                WITH a, count(*) AS out_deg
                ORDER BY out_deg DESC
                LIMIT $lim
                RETURN a.account_id AS acc
                """,
                lim=sample_accounts,
            ).data()
            accounts = [r["acc"] for r in acc_recs]

            for hops in (2, 3, 4):
                neo_lats: list[float] = []
                pg_lats: list[float] = []
                mismatches = 0
                total_peers = 0

                # Warm-up rapide
                if accounts:
                    ns.run(NEO4J_MULTIHOP_QUERIES[hops], acc=accounts[0]).single()
                    cur = pg_conn.cursor()
                    try:
                        cur.execute(PG_MULTIHOP_CTE, (accounts[0], hops, hops, accounts[0]))
                        cur.fetchone()
                    finally:
                        cur.close()

                for _ in range(repeats):
                    for acc in accounts:
                        t0 = time.perf_counter()
                        n_cnt = int(ns.run(NEO4J_MULTIHOP_QUERIES[hops], acc=acc).single()["cnt"])
                        neo_lats.append((time.perf_counter() - t0) * 1000.0)

                        t0 = time.perf_counter()
                        cur = pg_conn.cursor()
                        try:
                            cur.execute(PG_MULTIHOP_CTE, (acc, hops, hops, acc))
                            p_cnt = int(cur.fetchone()[0])
                        finally:
                            cur.close()
                        pg_lats.append((time.perf_counter() - t0) * 1000.0)

                        total_peers += n_cnt
                        if n_cnt != p_cnt:
                            mismatches += 1

                neo_stats = percentiles(neo_lats)
                pg_stats = percentiles(pg_lats)
                speedup = (pg_stats["p95_ms"] / neo_stats["p95_ms"]) if neo_stats["p95_ms"] > 0 else 0.0
                results["depths"][str(hops)] = {
                    "neo4j": neo_stats,
                    "postgres": pg_stats,
                    "speedup_p95": round(speedup, 2),
                    "mismatches": mismatches,
                    "total_peers_counted": total_peers,
                }
                rows.append(
                    {
                        "hops": hops,
                        "neo4j_p50_ms": neo_stats["p50_ms"],
                        "neo4j_p95_ms": neo_stats["p95_ms"],
                        "neo4j_p99_ms": neo_stats["p99_ms"],
                        "pg_p50_ms": pg_stats["p50_ms"],
                        "pg_p95_ms": pg_stats["p95_ms"],
                        "pg_p99_ms": pg_stats["p99_ms"],
                        "speedup_p95": round(speedup, 2),
                        "mismatches": mismatches,
                    }
                )
    finally:
        neo_driver.close()
        pg_conn.close()

    save_json("01_graph_vs_sql", results)
    save_csv("01_graph_vs_sql", rows)
    save_bar_chart(
        "01_graph_vs_sql_p95.png",
        "Multi-sauts (p95 ms) : Neo4j Cypher vs PostgreSQL CTE récursive",
        "Profondeur (sauts)",
        "Latence p95 (ms)",
        [f"{h} sauts" for h in (2, 3, 4)],
        {
            "Neo4j (Cypher)": [results["depths"][str(h)]["neo4j"]["p95_ms"] for h in (2, 3, 4)],
            "PostgreSQL (CTE)": [results["depths"][str(h)]["postgres"]["p95_ms"] for h in (2, 3, 4)],
        },
        log_scale=True,
    )
    return results


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--accounts", type=int, default=20)
    parser.add_argument("--repeats", type=int, default=2)
    args = parser.parse_args()
    import json

    print(json.dumps(run_benchmark(get_settings(), args.accounts, args.repeats), indent=2))


if __name__ == "__main__":
    main()
