"""Benchmark 3 : Fenêtre glissante vélocité — Redis (ZSET + Lua) vs Cassandra vs PostgreSQL."""

from __future__ import annotations

import argparse
import json
import time
from datetime import UTC, datetime
from typing import Any

from benchmarks.utils import save_bar_chart, save_csv, save_json
from src.common.cassandra_client import connect_cassandra
from src.common.metrics import percentiles
from src.common.postgres_client import connect_postgres
from src.common.redis_client import connect_redis, load_lua_script
from src.config.settings import Settings, get_settings


def run_benchmark(
    settings: Settings,
    sample_queries: int = 100,
) -> dict[str, Any]:
    r = connect_redis(settings)
    lua_check = load_lua_script(r, "check_velocity.lua")
    cluster, cass = connect_cassandra(settings)
    pg = connect_postgres(settings, autocommit=True)

    redis_lats: list[float] = []
    cass_lats: list[float] = []
    pg_lats: list[float] = []

    try:
        # Sélectionner des couples (account_id, tx_ts_ms) réels présents dans PostgreSQL
        cur = pg.cursor()
        try:
            cur.execute(
                """
                SELECT account_id, tx_epoch_ms
                FROM transactions
                ORDER BY tx_epoch_ms DESC
                LIMIT %s
                """,
                (sample_queries,),
            )
            samples = cur.fetchall()
        finally:
            cur.close()

        cass_stmt = cass.prepare(
            """
            SELECT amount FROM transactions_by_account_month
            WHERE account_id = ? AND year_month = ?
              AND tx_ts >= ? AND tx_ts <= ?
            """
        )

        win_ms = settings.velocity_sum_window_ms

        for acc_id, ts_ms in samples:
            dt_end = datetime.fromtimestamp(ts_ms / 1000.0, tz=UTC)
            dt_start = datetime.fromtimestamp((ts_ms - win_ms) / 1000.0, tz=UTC)
            ym = dt_end.strftime("%Y-%m")

            # Redis ZSET + Lua
            t0 = time.perf_counter()
            lua_check(keys=[f"vel:{acc_id}"], args=[str(ts_ms), str(win_ms), "0"])
            redis_lats.append((time.perf_counter() - t0) * 1000.0)

            # Cassandra partition + clustering range scan
            t0 = time.perf_counter()
            rows = list(
                cass.execute(
                    cass_stmt,
                    (acc_id, ym, dt_start.replace(tzinfo=None), dt_end.replace(tzinfo=None)),
                )
            )
            _ = sum(float(row.amount) for row in rows)
            cass_lats.append((time.perf_counter() - t0) * 1000.0)

            # PostgreSQL B-Tree range scan
            t0 = time.perf_counter()
            cur = pg.cursor()
            try:
                cur.execute(
                    """
                    SELECT COUNT(*), COALESCE(SUM(amount), 0)
                    FROM transactions
                    WHERE account_id = %s
                      AND tx_epoch_ms >= %s AND tx_epoch_ms <= %s
                    """,
                    (acc_id, ts_ms - win_ms, ts_ms),
                )
                cur.fetchone()
            finally:
                cur.close()
            pg_lats.append((time.perf_counter() - t0) * 1000.0)
    finally:
        r.close()
        cluster.shutdown()
        pg.close()

    r_stats = percentiles(redis_lats)
    c_stats = percentiles(cass_lats)
    p_stats = percentiles(pg_lats)

    results = {
        "benchmark": "sliding_window_velocity",
        "queries": len(samples),
        "window_ms": win_ms,
        "redis_lua": r_stats,
        "cassandra_range": c_stats,
        "postgres_btree": p_stats,
    }
    save_json("03_velocity_window", results)
    save_csv(
        "03_velocity_window",
        [
            {"engine": "redis_zset_lua", **r_stats},
            {"engine": "cassandra_twcs", **c_stats},
            {"engine": "postgres_btree", **p_stats},
        ],
    )
    save_bar_chart(
        "03_velocity_window.png",
        "Fenêtre glissante de vélocité (p50 / p95 / p99 ms)",
        "Moteur",
        "Latence (ms)",
        ["Redis (ZSET+Lua)", "Cassandra (range)", "PostgreSQL (B-Tree)"],
        {
            "p50": [r_stats["p50_ms"], c_stats["p50_ms"], p_stats["p50_ms"]],
            "p95": [r_stats["p95_ms"], c_stats["p95_ms"], p_stats["p95_ms"]],
            "p99": [r_stats["p99_ms"], c_stats["p99_ms"], p_stats["p99_ms"]],
        },
        log_scale=True,
    )
    return results


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--queries", type=int, default=100)
    args = parser.parse_args()
    print(json.dumps(run_benchmark(get_settings(), args.queries), indent=2))


if __name__ == "__main__":
    main()
