"""Benchmark 5 : Tunable Consistency Cassandra (CAP) — ONE vs LOCAL_QUORUM vs ALL.

En mode single-node, mesure la latence nominale et indique clairement `cluster_nodes=1`.
En mode 3 nœuds (`docker-compose.cassandra-cluster.yml`), peut arrêter brièvement
`fraud-cassandra-3` (`--with-node-failure`) pour démontrer le compromis AP/CP réel.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import time
import uuid
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

from cassandra import ConsistencyLevel
from cassandra.query import SimpleStatement

from benchmarks.utils import save_bar_chart, save_csv, save_json
from src.common.cassandra_client import connect_cassandra
from src.common.metrics import percentiles
from src.config.settings import Settings, get_settings


def _probe_consistency(
    session: Any,
    cl_name: str,
    cl_val: int,
    ops: int = 40,
) -> dict[str, Any]:
    write_lats: list[float] = []
    read_lats: list[float] = []
    w_ok = w_fail = r_ok = r_fail = 0
    acc = f"CAP-BENCH-{cl_name}"
    ym = "2026-12"

    ins = SimpleStatement(
        """
        INSERT INTO transactions_by_account_month
        (account_id, year_month, tx_ts, tx_id, event_type, amount, currency, channel)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        """,
        consistency_level=cl_val,
    )
    sel = SimpleStatement(
        "SELECT tx_id, amount FROM transactions_by_account_month WHERE account_id = %s AND year_month = %s LIMIT 5",
        consistency_level=cl_val,
    )

    for _ in range(ops):
        t0 = time.perf_counter()
        try:
            session.execute(
                ins,
                (acc, ym, datetime.now(UTC).replace(tzinfo=None), uuid.uuid4(), "PAYMENT", Decimal("10.00"), "EUR", "CARD"),
            )
            write_lats.append((time.perf_counter() - t0) * 1000.0)
            w_ok += 1
        except Exception:
            w_fail += 1

        t0 = time.perf_counter()
        try:
            list(session.execute(sel, (acc, ym)))
            read_lats.append((time.perf_counter() - t0) * 1000.0)
            r_ok += 1
        except Exception:
            r_fail += 1

    return {
        "consistency": cl_name,
        "write_ok": w_ok,
        "write_fail": w_fail,
        "write_success_pct": round(100.0 * w_ok / ops, 1),
        "write_latency": percentiles(write_lats),
        "read_ok": r_ok,
        "read_fail": r_fail,
        "read_success_pct": round(100.0 * r_ok / ops, 1),
        "read_latency": percentiles(read_lats),
    }


def run_benchmark(settings: Settings, ops: int = 40, with_node_failure: bool = False) -> dict[str, Any]:
    cluster, session = connect_cassandra(settings)
    levels = [
        ("ONE", ConsistencyLevel.ONE),
        ("LOCAL_QUORUM", ConsistencyLevel.LOCAL_QUORUM),
        ("ALL", ConsistencyLevel.ALL),
    ]
    results: dict[str, Any] = {
        "benchmark": "cassandra_tunable_consistency",
        "cluster_nodes": len(cluster.metadata.all_hosts()),
        "nominal": {},
        "degraded": {},
    }
    rows: list[dict[str, Any]] = []

    try:
        for name, val in levels:
            res = _probe_consistency(session, name, val, ops=ops)
            results["nominal"][name] = res
            rows.append(
                {
                    "phase": "nominal",
                    "consistency": name,
                    "write_ok_pct": res["write_success_pct"],
                    "write_p95_ms": res["write_latency"]["p95_ms"],
                    "read_ok_pct": res["read_success_pct"],
                    "read_p95_ms": res["read_latency"]["p95_ms"],
                }
            )

        if with_node_failure and results["cluster_nodes"] >= 3:
            subprocess.run(["docker", "stop", "fraud-cassandra-3"], check=True)
            time.sleep(5)
            try:
                for name, val in levels:
                    res = _probe_consistency(session, name, val, ops=ops)
                    results["degraded"][name] = res
                    rows.append(
                        {
                            "phase": "degraded_1_node_down",
                            "consistency": name,
                            "write_ok_pct": res["write_success_pct"],
                            "write_p95_ms": res["write_latency"]["p95_ms"],
                            "read_ok_pct": res["read_success_pct"],
                            "read_p95_ms": res["read_latency"]["p95_ms"],
                        }
                    )
            finally:
                subprocess.run(["docker", "start", "fraud-cassandra-3"], check=False)
    finally:
        cluster.shutdown()

    save_json("05_cassandra_cap", results)
    save_csv("05_cassandra_cap", rows)
    save_bar_chart(
        "05_cassandra_cap_nominal.png",
        f"Cassandra Tunable Consistency ({results['cluster_nodes']} nœud(s)) — Latence p95 (ms)",
        "Niveau de cohérence",
        "Latence p95 (ms)",
        ["ONE", "LOCAL_QUORUM", "ALL"],
        {
            "Écriture p95": [results["nominal"][n]["write_latency"]["p95_ms"] for n in ("ONE", "LOCAL_QUORUM", "ALL")],
            "Lecture p95": [results["nominal"][n]["read_latency"]["p95_ms"] for n in ("ONE", "LOCAL_QUORUM", "ALL")],
        },
    )
    return results


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--ops", type=int, default=40)
    parser.add_argument("--with-node-failure", action="store_true")
    args = parser.parse_args()
    print(json.dumps(run_benchmark(get_settings(), args.ops, args.with_node_failure), indent=2))


if __name__ == "__main__":
    main()
