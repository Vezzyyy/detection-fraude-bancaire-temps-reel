"""Orchestrateur lançant tous les consumers + le moteur de scoring en parallèle.

Usage :
  python -m src.consumers.run_all --idle-stop 8 --predictions-out data/small/predictions.jsonl
"""

from __future__ import annotations

import argparse
import json
import signal
import threading
from typing import Any

from src.config.settings import get_settings
from src.consumers.cassandra_consumer import CassandraTransactionConsumer
from src.consumers.mongo_consumer import MongoAlertConsumer
from src.consumers.neo4j_consumer import Neo4jTransactionConsumer
from src.consumers.postgres_consumer import PostgresTransactionConsumer
from src.consumers.redis_consumer import RedisTransactionConsumer
from src.scoring.engine import ScoringEngine


def run_pipeline(
    idle_stop: float | None = None,
    include_postgres: bool = False,
    predictions_out: str | None = None,
    batch_size: int = 100,
) -> dict[str, Any]:
    settings = get_settings()
    services: list[Any] = [
        CassandraTransactionConsumer(settings, batch_size=batch_size),
        RedisTransactionConsumer(settings),
        Neo4jTransactionConsumer(settings, batch_size=batch_size),
        ScoringEngine(settings),
        MongoAlertConsumer(settings),
    ]
    if include_postgres:
        services.append(PostgresTransactionConsumer(settings, batch_size=batch_size))

    results: dict[str, Any] = {}
    errors: dict[str, str] = {}
    lock = threading.Lock()

    def _handle_stop(_sig: int, _frame: Any) -> None:
        for svc in services:
            svc.request_stop()

    if threading.current_thread() is threading.main_thread():
        signal.signal(signal.SIGINT, _handle_stop)
        signal.signal(signal.SIGTERM, _handle_stop)

    def _worker(svc: Any) -> None:
        name = getattr(svc, "group_id", type(svc).__name__)
        try:
            if isinstance(svc, ScoringEngine):
                # Laisse un peu plus de marge au scoring pour vider la file après les writers
                idle = (idle_stop + 3.0) if idle_stop is not None else None
                snap = svc.run(stop_after_idle_s=idle, predictions_out=predictions_out)
            elif isinstance(svc, MongoAlertConsumer):
                idle = (idle_stop + 6.0) if idle_stop is not None else None
                snap = svc.run(stop_after_idle_s=idle)
            else:
                snap = svc.run(stop_after_idle_s=idle_stop)
            with lock:
                results[name] = snap
        except Exception as exc:
            with lock:
                errors[name] = f"{type(exc).__name__}: {exc}"

    threads = [threading.Thread(target=_worker, args=(svc,), daemon=True) for svc in services]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    return {"services": results, "errors": errors}


def main() -> None:
    parser = argparse.ArgumentParser(description="Exécution unifiée du pipeline NoSQL")
    parser.add_argument("--idle-stop", type=float, default=None)
    parser.add_argument("--include-postgres", action="store_true")
    parser.add_argument("--predictions-out", type=str, default=None)
    parser.add_argument("--batch-size", type=int, default=100)
    args = parser.parse_args()
    out = run_pipeline(
        idle_stop=args.idle_stop,
        include_postgres=args.include_postgres,
        predictions_out=args.predictions_out,
        batch_size=args.batch_size,
    )
    print(json.dumps(out, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
