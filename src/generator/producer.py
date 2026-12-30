"""Producteur Redpanda + initialisation idempotente des référentiels (KYC, blacklists).

Usage :
  python -m src.generator.producer --scale small --seed-stores
  python -m src.generator.producer --scale small --limit 500 --rate 100 --inject-errors
"""

from __future__ import annotations

import argparse
import json
import random
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from pymongo import UpdateOne
from pymongo.errors import BulkWriteError

from src.common.kafka_utils import make_producer
from src.common.logging_utils import get_logger
from src.common.mongo_client import MongoReplicaRouter
from src.common.neo4j_client import connect_neo4j
from src.common.postgres_client import connect_postgres
from src.common.redis_client import connect_redis
from src.config.settings import Settings, get_settings
from src.generator.synthetic import generate_dataset

logger = get_logger("generator.producer")


def seed_mongo_customers(settings: Settings, entities: dict[str, Any]) -> int:
    router = MongoReplicaRouter(settings)
    try:
        ops = []
        for c in entities["customers"]:
            doc = {
                "customer_id": c["customer_id"],
                "full_name": c["full_name"],
                "email": c["email"],
                "risk_tier": c["risk_tier"],
                "kyc": {
                    "status": c["kyc"]["status"],
                    "country": c["kyc"]["country"],
                    "id_document_type": c["kyc"]["id_document_type"],
                    "verified_at": datetime.fromisoformat(c["kyc"]["verified_at"].replace("Z", "+00:00"))
                    if c["kyc"]["verified_at"]
                    else None,
                    "addresses": c["kyc"]["addresses"],
                },
                "thresholds": c["thresholds"],
                "accounts": c["accounts"],
                "created_at": datetime.fromisoformat(c["created_at"].replace("Z", "+00:00")),
                "updated_at": datetime.now(UTC),
            }
            ops.append(UpdateOne({"customer_id": doc["customer_id"]}, {"$set": doc}, upsert=True))
        if not ops:
            return 0

        def _write(db: Any) -> int:
            try:
                res = db["customers"].bulk_write(ops, ordered=False)
                return res.upserted_count + res.modified_count + res.matched_count
            except BulkWriteError as exc:
                logger.warning("BulkWrite partiel Mongo customers", extra={"extra_fields": {"errors": len(exc.details.get("writeErrors", []))}})
                return exc.details.get("nUpserted", 0) + exc.details.get("nMatched", 0)

        return router.execute_with_failover(_write)
    finally:
        router.close()


def seed_redis_blacklists(settings: Settings, entities: dict[str, Any]) -> dict[str, int]:
    """Charge les blacklists PERMANENTES (SANS TTL → protégées par `volatile-lru`)."""
    r = connect_redis(settings)
    bl = entities["pre_blacklisted"]
    pipe = r.pipeline()
    if bl["accounts"]:
        pipe.sadd("blacklist:accounts", *bl["accounts"])
    if bl["devices"]:
        pipe.sadd("blacklist:devices", *bl["devices"])
    if bl["ips"]:
        pipe.sadd("blacklist:ips", *bl["ips"])
    pipe.execute()
    return {
        "accounts": r.scard("blacklist:accounts"),
        "devices": r.scard("blacklist:devices"),
        "ips": r.scard("blacklist:ips"),
    }


def seed_neo4j_entities(settings: Settings, entities: dict[str, Any]) -> None:
    """Seed idempotent des clients, comptes (incluant pré-blacklistés) et commerçants."""
    driver = connect_neo4j(settings)
    try:
        with driver.session() as session:
            session.run(
                """
                UNWIND $rows AS row
                MERGE (c:Customer {customer_id: row.customer_id})
                SET c.risk_tier = row.risk_tier
                """,
                rows=[
                    {"customer_id": c["customer_id"], "risk_tier": c["risk_tier"]}
                    for c in entities["customers"]
                ],
            )
            session.run(
                """
                UNWIND $rows AS row
                MERGE (a:Account {account_id: row.account_id})
                SET a.status = row.status
                WITH a, row
                MATCH (c:Customer {customer_id: row.customer_id})
                MERGE (c)-[:OWNS]->(a)
                """,
                rows=[
                    {
                        "account_id": a["account_id"],
                        "customer_id": a["customer_id"],
                        "status": a["status"],
                    }
                    for a in entities["accounts"]
                ],
            )
            session.run(
                """
                UNWIND $rows AS row
                MERGE (m:Merchant {merchant_id: row.merchant_id})
                SET m.category = row.merchant_category,
                    m.name = row.name
                """,
                rows=entities["merchants"],
            )
            session.run(
                """
                UNWIND $rows AS row
                MERGE (i:IP {address: row.ip_address})
                SET i.country = row.country,
                    i.is_proxy = row.is_proxy
                """,
                rows=entities["ips"],
            )
    finally:
        driver.close()


def seed_postgres_entities(settings: Settings, entities: dict[str, Any]) -> None:
    conn = connect_postgres(settings, autocommit=False)
    cur = conn.cursor()
    try:
        cur.executemany(
            """
            INSERT INTO customers (customer_id, full_name, email, risk_tier, country)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (customer_id) DO NOTHING
            """,
            [
                (c["customer_id"], c["full_name"], c["email"], c["risk_tier"], c["kyc"]["country"])
                for c in entities["customers"]
            ],
        )
        cur.executemany(
            """
            INSERT INTO accounts (account_id, customer_id, status, currency)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (account_id) DO NOTHING
            """,
            [
                (a["account_id"], a["customer_id"], a["status"], a["currency"])
                for a in entities["accounts"]
            ],
        )
        cur.executemany(
            """
            INSERT INTO devices (device_id, fingerprint, device_type)
            VALUES (%s, %s, %s)
            ON CONFLICT (device_id) DO NOTHING
            """,
            [(d["device_id"], d["fingerprint"], d["device_type"]) for d in entities["devices"]],
        )
        cur.executemany(
            """
            INSERT INTO ips (ip_address, country, is_proxy)
            VALUES (%s, %s, %s)
            ON CONFLICT (ip_address) DO NOTHING
            """,
            [(ip["ip_address"], ip["country"], ip["is_proxy"]) for ip in entities["ips"]],
        )
        cur.executemany(
            """
            INSERT INTO merchants (merchant_id, name, merchant_category, country)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (merchant_id) DO NOTHING
            """,
            [
                (m["merchant_id"], m["name"], m["merchant_category"], m["country"])
                for m in entities["merchants"]
            ],
        )
        conn.commit()
    finally:
        cur.close()
        conn.close()


def publish_transactions(
    settings: Settings,
    tx_file: Path,
    limit: int | None = None,
    rate_tx_per_s: float = 0.0,
    inject_errors: bool = False,
) -> dict[str, int]:
    producer = make_producer(settings, client_id="fraud-synthetic-producer")
    sent = 0
    duplicates_injected = 0
    corrupt_injected = 0
    recent_samples: list[dict[str, Any]] = []
    rng = random.Random(1337)
    t_start = time.monotonic()

    with tx_file.open("r", encoding="utf-8") as f:
        for line in f:
            if limit is not None and sent >= limit:
                break
            line = line.strip()
            if not line:
                continue
            tx = json.loads(line)
            tx["produced_at_ms"] = int(time.time() * 1000)

            payload = json.dumps(tx, ensure_ascii=False).encode("utf-8")
            producer.produce(
                settings.topic_raw,
                key=tx["account_id"].encode("utf-8"),
                value=payload,
            )
            sent += 1

            if len(recent_samples) < 50:
                recent_samples.append(tx)

            # Injection optionnelle de doublons / JSON corrompu pour tester idempotence & DLQ
            if inject_errors and sent % 500 == 0:
                dup = dict(rng.choice(recent_samples))
                dup["produced_at_ms"] = int(time.time() * 1000)
                producer.produce(
                    settings.topic_raw,
                    key=dup["account_id"].encode("utf-8"),
                    value=json.dumps(dup, ensure_ascii=False).encode("utf-8"),
                )
                duplicates_injected += 1

            if inject_errors and sent % 1000 == 0:
                producer.produce(
                    settings.topic_raw,
                    key=b"CORRUPT",
                    value=b'{"tx_id":"INVALID_JSON", broken',
                )
                corrupt_injected += 1

            if sent % 500 == 0:
                producer.poll(0)

            if rate_tx_per_s > 0:
                expected_elapsed = sent / rate_tx_per_s
                actual_elapsed = time.monotonic() - t_start
                if expected_elapsed > actual_elapsed:
                    time.sleep(expected_elapsed - actual_elapsed)

    producer.flush(timeout=30.0)
    elapsed = max(0.001, time.monotonic() - t_start)
    logger.info(
        "Publication Redpanda terminée",
        extra={
            "extra_fields": {
                "sent": sent,
                "duplicates_injected": duplicates_injected,
                "corrupt_injected": corrupt_injected,
                "elapsed_s": round(elapsed, 2),
                "tx_per_s": round(sent / elapsed, 1),
            }
        },
    )
    return {
        "sent": sent,
        "duplicates_injected": duplicates_injected,
        "corrupt_injected": corrupt_injected,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Producteur Redpanda (synthétique + seed référentiels)")
    parser.add_argument("--scale", choices=["small", "medium", "large"], default="small")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--regenerate", action="store_true")
    parser.add_argument("--seed-stores", action="store_true", help="Seed MongoDB KYC, Redis blacklists, Neo4j")
    parser.add_argument("--seed-postgres", action="store_true", help="Seed PostgreSQL témoin")
    parser.add_argument("--no-publish", action="store_true", help="Seed uniquement sans publier")
    parser.add_argument("--limit", type=int, default=None)
    parser.add_argument("--rate", type=float, default=0.0, help="Débit tx/s (0 = débit maximal)")
    parser.add_argument("--inject-errors", action="store_true", help="Injecte doublons et JSON corrompus")
    args = parser.parse_args()

    settings = get_settings()
    data_dir = settings.data_dir / args.scale
    entities_file = data_dir / "entities.json"
    tx_file = data_dir / "transactions.jsonl"

    if args.regenerate or not entities_file.exists() or not tx_file.exists():
        summary = generate_dataset(scale=args.scale, seed=args.seed, out_dir=data_dir)
        logger.info("Dataset synthétique généré", extra={"extra_fields": summary})

    entities = json.loads(entities_file.read_text(encoding="utf-8"))

    if args.seed_stores:
        n_cust = seed_mongo_customers(settings, entities)
        bl_counts = seed_redis_blacklists(settings, entities)
        seed_neo4j_entities(settings, entities)
        logger.info(
            "Référentiels initialisés",
            extra={"extra_fields": {"mongo_customers": n_cust, "redis_blacklists": bl_counts}},
        )

    if args.seed_postgres:
        seed_postgres_entities(settings, entities)
        logger.info("Référentiels PostgreSQL initialisés")

    if not args.no_publish:
        stats = publish_transactions(
            settings,
            tx_file,
            limit=args.limit,
            rate_tx_per_s=args.rate,
            inject_errors=args.inject_errors,
        )
        print(json.dumps(stats, indent=2))


if __name__ == "__main__":
    main()
