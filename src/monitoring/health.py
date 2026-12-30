"""Sondes de santé temps réel des 4 moteurs NoSQL, Redpanda et du Replica Set MongoDB."""

from __future__ import annotations

import time
from typing import Any

from confluent_kafka import TopicPartition

from src.common.cassandra_client import connect_cassandra
from src.common.kafka_utils import make_admin, make_consumer
from src.common.mongo_client import MongoReplicaRouter
from src.common.neo4j_client import connect_neo4j
from src.common.redis_client import connect_redis
from src.config.settings import Settings


def check_redpanda(settings: Settings) -> dict[str, Any]:
    t0 = time.perf_counter()
    try:
        admin = make_admin(settings)
        md = admin.list_topics(timeout=3.0)
        return {
            "ok": True,
            "latency_ms": round((time.perf_counter() - t0) * 1000, 2),
            "brokers": len(md.brokers),
            "topics": sorted(t for t in md.topics if not t.startswith("_")),
        }
    except Exception as exc:
        return {"ok": False, "error": str(exc)}


def get_consumer_lag(settings: Settings, group_id: str, topic: str) -> int | None:
    try:
        c = make_consumer(settings, group_id=group_id)
        try:
            md = c.list_topics(topic, timeout=2.0)
            if topic not in md.topics:
                return None
            tps = [TopicPartition(topic, p) for p in md.topics[topic].partitions]
            committed = c.committed(tps, timeout=2.0)
            total_lag = 0
            for tp in committed:
                _low, high = c.get_watermark_offsets(tp, timeout=2.0)
                pos = tp.offset if tp.offset >= 0 else 0
                total_lag += max(0, high - pos)
            return total_lag
        finally:
            c.close()
    except Exception:
        return None


def check_cassandra(settings: Settings) -> dict[str, Any]:
    t0 = time.perf_counter()
    try:
        cluster, session = connect_cassandra(settings)
        try:
            row = session.execute("SELECT release_version FROM system.local").one()
            hosts = [
                {"addr": str(h.address), "up": h.is_up, "dc": h.datacenter, "rack": h.rack}
                for h in cluster.metadata.all_hosts()
            ]
            return {
                "ok": True,
                "latency_ms": round((time.perf_counter() - t0) * 1000, 2),
                "version": row.release_version if row else "?",
                "nodes": hosts,
            }
        finally:
            cluster.shutdown()
    except Exception as exc:
        return {"ok": False, "error": str(exc)}


def check_redis(settings: Settings) -> dict[str, Any]:
    t0 = time.perf_counter()
    try:
        r = connect_redis(settings)
        try:
            r.ping()
            mem = r.info("memory")
            stats = r.info("stats")
            return {
                "ok": True,
                "latency_ms": round((time.perf_counter() - t0) * 1000, 2),
                "used_memory_human": mem.get("used_memory_human"),
                "maxmemory_human": mem.get("maxmemory_human"),
                "policy": mem.get("maxmemory_policy"),
                "evicted_keys": stats.get("evicted_keys", 0),
                "dbsize": r.dbsize(),
            }
        finally:
            r.close()
    except Exception as exc:
        return {"ok": False, "error": str(exc)}


def check_neo4j(settings: Settings) -> dict[str, Any]:
    t0 = time.perf_counter()
    try:
        d = connect_neo4j(settings)
        try:
            with d.session() as s:
                nodes = s.run("MATCH (n) RETURN count(n) AS c").single()["c"]
                rels = s.run("MATCH ()-[r]->() RETURN count(r) AS c").single()["c"]
            return {
                "ok": True,
                "latency_ms": round((time.perf_counter() - t0) * 1000, 2),
                "nodes": nodes,
                "relationships": rels,
            }
        finally:
            d.close()
    except Exception as exc:
        return {"ok": False, "error": str(exc)}


def check_mongo(settings: Settings) -> dict[str, Any]:
    t0 = time.perf_counter()
    try:
        router = MongoReplicaRouter(settings)
        try:
            ok = router.ping()
            st = router.replica_status()
            alerts = router.execute_with_failover(
                lambda db: db["fraud_alerts"].count_documents({}), max_wait_s=3.0
            )
            customers = router.execute_with_failover(
                lambda db: db["customers"].count_documents({}), max_wait_s=3.0
            )
            return {
                "ok": ok,
                "latency_ms": round((time.perf_counter() - t0) * 1000, 2),
                "mode": router.mode,
                "replica_set": st,
                "customers": customers,
                "alerts": alerts,
            }
        finally:
            router.close()
    except Exception as exc:
        return {"ok": False, "error": str(exc)}


def check_all(settings: Settings) -> dict[str, Any]:
    return {
        "redpanda": check_redpanda(settings),
        "cassandra": check_cassandra(settings),
        "redis": check_redis(settings),
        "neo4j": check_neo4j(settings),
        "mongodb": check_mongo(settings),
    }
