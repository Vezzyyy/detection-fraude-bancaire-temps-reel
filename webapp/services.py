"""Couche de services résilients réutilisant `src/common/` sans modifier la logique métier."""

from __future__ import annotations

import json
import logging
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from datetime import UTC, datetime
from typing import Any

import redis
from cassandra.cluster import Cluster, Session
from confluent_kafka import KafkaError, TopicPartition
from neo4j import Driver

from src.common.cassandra_client import connect_cassandra
from src.common.kafka_utils import make_consumer, make_producer
from src.common.mongo_client import MongoReplicaRouter
from src.common.neo4j_client import connect_neo4j
from src.common.postgres_client import connect_postgres
from src.common.redis_client import connect_redis
from src.config.settings import PROJECT_ROOT, Settings, get_settings
from src.monitoring.health import (
    check_redpanda,
    get_consumer_lag,
)

BENCH_RESULTS_DIR = PROJECT_ROOT / "benchmarks" / "results"
RESPONSE_CACHE_TTL_SECONDS = 2.5
logger = logging.getLogger(__name__)


def _serialize_mongo(obj: Any) -> Any:
    if isinstance(obj, datetime):
        return obj.isoformat()
    if isinstance(obj, list):
        return [_serialize_mongo(x) for x in obj]
    if isinstance(obj, dict):
        return {k: _serialize_mongo(v) for k, v in obj.items() if k != "_id"}
    if hasattr(obj, "__str__") and type(obj).__name__ == "ObjectId":
        return str(obj)
    return obj


class PolyglotService:
    """Façade thread-safe et tolérante aux pannes partielles des moteurs."""

    def __init__(self, settings: Settings | None = None) -> None:
        self.settings = settings or get_settings()
        self._lock = threading.Lock()
        self._resource_lock = threading.RLock()
        self._cache_lock = threading.RLock()
        self._pipeline_lock = threading.Lock()
        self._pipeline_running = False
        self._last_pipeline_run: dict[str, Any] | None = None
        self._response_cache: dict[str, tuple[float, dict[str, Any]]] = {}
        self._mongo: MongoReplicaRouter | None = None
        self._redis: redis.Redis | None = None
        self._redis_probe: redis.Redis | None = None
        self._neo4j: Driver | None = None
        self._cassandra_cluster: Cluster | None = None
        self._cassandra_session: Session | None = None

    def initialize(self) -> None:
        self._mongo_router()
        self._get_redis_client()
        self._get_redis_client(probe=True)
        self._get_neo4j_driver()
        try:
            self._get_cassandra_connection()
        except Exception:
            logger.exception("Unable to initialize the Cassandra connection pool")

    def warm_caches(self) -> None:
        self.get_supervision()
        self.get_dashboard()

    def close(self) -> None:
        with self._resource_lock:
            mongo, self._mongo = self._mongo, None
            redis_client, self._redis = self._redis, None
            redis_probe, self._redis_probe = self._redis_probe, None
            neo4j_driver, self._neo4j = self._neo4j, None
            cassandra_cluster, self._cassandra_cluster = self._cassandra_cluster, None
            self._cassandra_session = None

        if mongo is not None:
            mongo.close()
        if redis_client is not None:
            redis_client.close()
        if redis_probe is not None:
            redis_probe.close()
        if neo4j_driver is not None:
            neo4j_driver.close()
        if cassandra_cluster is not None:
            cassandra_cluster.shutdown()

    def _mongo_router(self) -> MongoReplicaRouter:
        with self._resource_lock:
            if self._mongo is None:
                self._mongo = MongoReplicaRouter(self.settings)
            return self._mongo

    def _get_redis_client(self, probe: bool = False) -> redis.Redis:
        with self._resource_lock:
            client = self._redis_probe if probe else self._redis
            if client is None:
                if probe:
                    client = connect_redis(
                        self.settings,
                        socket_connect_timeout=1.5,
                        socket_timeout=1.5,
                        retry_on_timeout=False,
                        max_retries=0,
                    )
                    self._redis_probe = client
                else:
                    client = connect_redis(self.settings)
                    self._redis = client
            return client

    def _get_neo4j_driver(self) -> Driver:
        with self._resource_lock:
            if self._neo4j is None:
                self._neo4j = connect_neo4j(self.settings)
            return self._neo4j

    def _get_cassandra_connection(self) -> tuple[Cluster, Session]:
        with self._resource_lock:
            if self._cassandra_cluster is None or self._cassandra_session is None:
                self._cassandra_cluster, self._cassandra_session = connect_cassandra(self.settings)
            return self._cassandra_cluster, self._cassandra_session

    def _cached_response(self, key: str) -> dict[str, Any] | None:
        entry = self._response_cache.get(key)
        if entry is None or time.monotonic() - entry[0] >= RESPONSE_CACHE_TTL_SECONDS:
            return None
        return deepcopy(entry[1])

    def _store_response(self, key: str, value: dict[str, Any]) -> None:
        self._response_cache[key] = (time.monotonic(), deepcopy(value))

    # -------------------------------------------------------------------------
    # Santé & Supervision
    # -------------------------------------------------------------------------
    def _check_mongo_fast(self) -> dict[str, Any]:
        t0 = time.perf_counter()
        router = self._mongo_router()
        try:
            st = router.replica_status()
            members = st.get("members", [])
            has_primary = any(m.get("stateStr") == "PRIMARY" and m.get("health") == 1 for m in members)
            customers = 0
            alerts = 0
            audit_logs = 0
            if has_primary:
                counts = router.execute_with_failover(
                    lambda db: {
                        "customers": db["customers"].count_documents({}),
                        "alerts": db["fraud_alerts"].count_documents({}),
                        "open_alerts": db["fraud_alerts"].count_documents({"status": "OPEN"}),
                        "audit_logs": db["analyst_audit_logs"].count_documents({}),
                    },
                    max_wait_s=2.5,
                )
                customers = counts["customers"]
                alerts = counts["alerts"]
                open_alerts = counts["open_alerts"]
                audit_logs = counts["audit_logs"]
            else:
                open_alerts = 0
            return {
                "ok": bool(has_primary),
                "latency_ms": round((time.perf_counter() - t0) * 1000, 2),
                "mode": router.mode,
                "replica_set": st,
                "customers": customers,
                "alerts": alerts,
                "open_alerts": open_alerts,
                "audit_logs": audit_logs,
            }
        except Exception as exc:
            return {"ok": False, "error": str(exc), "replica_set": {"set": self.settings.mongo_rs_name, "members": []}}

    def _check_cassandra_details(self) -> dict[str, Any]:
        t0 = time.perf_counter()
        try:
            cluster, session = self._get_cassandra_connection()
            version = session.execute("SELECT release_version FROM system.local").one()
            hosts = [
                {"addr": str(host.address), "up": host.is_up, "dc": host.datacenter, "rack": host.rack}
                for host in cluster.metadata.all_hosts()
            ]
            rows = list(
                session.execute(
                    """
                    SELECT table_name, default_time_to_live, compaction
                    FROM system_schema.tables
                    WHERE keyspace_name = %s
                    """,
                    (self.settings.cassandra_keyspace,),
                )
            )
            tx_row = session.execute("SELECT count(*) AS cnt FROM transactions_by_id").one()
            return {
                "ok": True,
                "latency_ms": round((time.perf_counter() - t0) * 1000, 2),
                "version": version.release_version if version else "?",
                "nodes": hosts,
                "tx_count": int(tx_row.cnt) if tx_row else 0,
                "tables": [
                    {
                        "name": row.table_name,
                        "ttl_seconds": row.default_time_to_live,
                        "compaction": (row.compaction or {}).get("class", "").split(".")[-1],
                    }
                    for row in rows
                ],
            }
        except Exception as exc:
            return {"ok": False, "error": str(exc)}

    def _check_redis_details(self) -> dict[str, Any]:
        t0 = time.perf_counter()
        try:
            r = self._get_redis_client(probe=True)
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
                "blacklists": {
                    "accounts": r.scard("blacklist:accounts"),
                    "devices": r.scard("blacklist:devices"),
                    "ips": r.scard("blacklist:ips"),
                },
            }
        except Exception as exc:
            return {"ok": False, "error": str(exc), "latency_ms": round((time.perf_counter() - t0) * 1000, 2)}

    def _check_neo4j_details(self) -> dict[str, Any]:
        t0 = time.perf_counter()
        try:
            with self._get_neo4j_driver().session() as session:
                nodes = session.run("MATCH (n) RETURN count(n) AS c").single()["c"]
                relationships = session.run("MATCH ()-[r]->() RETURN count(r) AS c").single()["c"]
            return {
                "ok": True,
                "latency_ms": round((time.perf_counter() - t0) * 1000, 2),
                "nodes": nodes,
                "relationships": relationships,
            }
        except Exception as exc:
            return {"ok": False, "error": str(exc)}

    def _check_postgres(self) -> dict[str, Any]:
        t0 = time.perf_counter()
        conn = None
        cur = None
        try:
            conn = connect_postgres(self.settings, autocommit=True)
            cur = conn.cursor()
            cur.execute("SELECT count(*) FROM transactions")
            cnt = int(cur.fetchone()[0])
            return {
                "ok": True,
                "latency_ms": round((time.perf_counter() - t0) * 1000, 2),
                "tx_count": cnt,
            }
        except Exception as exc:
            return {"ok": False, "error": str(exc)}
        finally:
            if cur is not None:
                cur.close()
            if conn is not None:
                conn.close()

    def get_supervision(self) -> dict[str, Any]:
        with self._cache_lock:
            result = self._cached_response("supervision")
            cache_hit = result is not None
            if result is None:
                result = self._build_supervision()
                self._store_response("supervision", result)

        if cache_hit:
            result["redis"] = self._check_redis_details()
            core_engines = [result["redpanda"], result["mongodb"], result["cassandra"], result["redis"], result["neo4j"]]
            result["cluster_summary"]["up"] = sum(1 for engine in core_engines if engine.get("ok"))
        return deepcopy(result)

    def _build_supervision(self) -> dict[str, Any]:
        groups = [
            ("cassandra-writer", self.settings.topic_raw),
            ("redis-velocity-writer", self.settings.topic_raw),
            ("neo4j-graph-writer", self.settings.topic_raw),
            ("scoring-engine", self.settings.topic_raw),
            ("mongo-alerts-writer", self.settings.topic_alerts),
        ]
        lags: list[dict[str, Any]] = []
        with ThreadPoolExecutor(max_workers=11) as pool:
            f_rp = pool.submit(check_redpanda, self.settings)
            f_mg = pool.submit(self._check_mongo_fast)
            f_cs = pool.submit(self._check_cassandra_details)
            f_rd = pool.submit(self._check_redis_details)
            f_nj = pool.submit(self._check_neo4j_details)
            f_pg = pool.submit(self._check_postgres)

            redpanda = f_rp.result()
            lag_futures = (
                [(grp, tp, pool.submit(get_consumer_lag, self.settings, grp, tp)) for grp, tp in groups]
                if redpanda.get("ok")
                else []
            )
            mongo = f_mg.result()
            cassandra = f_cs.result()
            redis_info = f_rd.result()
            neo4j = f_nj.result()
            postgres = f_pg.result()

            for grp, tp, future in lag_futures:
                lags.append({"group": grp, "topic": tp, "lag": future.result()})
        redpanda["consumer_lags"] = lags

        core_engines = [redpanda, mongo, cassandra, redis_info, neo4j]
        up_count = sum(1 for e in core_engines if e.get("ok"))
        return {
            "checked_at": datetime.now(UTC).isoformat(),
            "cluster_summary": {"up": up_count, "total": len(core_engines)},
            "redpanda": redpanda,
            "mongodb": mongo,
            "cassandra": cassandra,
            "redis": redis_info,
            "neo4j": neo4j,
            "postgres": postgres,
        }

    # -------------------------------------------------------------------------
    # Vue 1 : Dashboard exécutif
    # -------------------------------------------------------------------------
    def get_dashboard(self) -> dict[str, Any]:
        with self._cache_lock:
            result = self._cached_response("dashboard")
            if result is None:
                result = self._build_dashboard()
                self._store_response("dashboard", result)
            return deepcopy(result)

    def _build_dashboard(self) -> dict[str, Any]:
        sup = self.get_supervision()

        # Métriques qualité depuis benchmarks/results/06_detection_quality.json
        quality = {"f1": None, "precision": None, "recall": None}
        q_file = BENCH_RESULTS_DIR / "06_detection_quality.json"
        if q_file.exists():
            try:
                q_data = json.loads(q_file.read_text(encoding="utf-8"))
                quality = {
                    "f1": q_data.get("f1"),
                    "precision": q_data.get("precision"),
                    "recall": q_data.get("recall"),
                }
            except Exception:
                pass

        # Agrégations MongoDB
        by_status: dict[str, int] = {}
        by_rule: dict[str, int] = {}
        score_buckets = {"50-59": 0, "60-69": 0, "70-79": 0, "80-89": 0, "90-100": 0}
        recent_alerts: list[dict[str, Any]] = []

        if sup["mongodb"].get("ok"):
            router = self._mongo_router()
            try:
                def _agg(db: Any) -> dict[str, Any]:
                    st_rows = list(
                        db["fraud_alerts"].aggregate(
                            [{"$group": {"_id": "$status", "count": {"$sum": 1}}}]
                        )
                    )
                    rule_rows = list(
                        db["fraud_alerts"].aggregate(
                            [
                                {"$unwind": "$triggered_rules"},
                                {"$group": {"_id": "$triggered_rules.rule_code", "count": {"$sum": 1}}},
                                {"$sort": {"count": -1}},
                            ]
                        )
                    )
                    scores = [
                        float(d["risk_score"])
                        for d in db["fraud_alerts"].find({}, {"risk_score": 1})
                    ]
                    recents = list(
                        db["fraud_alerts"]
                        .find({})
                        .sort([("created_at", -1), ("risk_score", -1)])
                        .limit(10)
                    )
                    return {
                        "st_rows": st_rows,
                        "rule_rows": rule_rows,
                        "scores": scores,
                        "recents": [_serialize_mongo(r) for r in recents],
                    }

                data = router.execute_with_failover(_agg, max_wait_s=3.0)
                by_status = {str(r["_id"]): int(r["count"]) for r in data["st_rows"]}
                by_rule = {str(r["_id"]): int(r["count"]) for r in data["rule_rows"]}
                for sc in data["scores"]:
                    if sc >= 90:
                        score_buckets["90-100"] += 1
                    elif sc >= 80:
                        score_buckets["80-89"] += 1
                    elif sc >= 70:
                        score_buckets["70-79"] += 1
                    elif sc >= 60:
                        score_buckets["60-69"] += 1
                    else:
                        score_buckets["50-59"] += 1
                recent_alerts = data["recents"]
            except Exception:
                pass

        return {
            "kpis": {
                "cassandra_tx_count": sup["cassandra"].get("tx_count"),
                "cassandra_ok": sup["cassandra"].get("ok", False),
                "open_alerts": sup["mongodb"].get("open_alerts", 0),
                "total_alerts": sup["mongodb"].get("alerts", 0),
                "mongodb_ok": sup["mongodb"].get("ok", False),
                "f1_score": quality["f1"],
                "precision": quality["precision"],
                "recall": quality["recall"],
                "redis_latency_ms": sup["redis"].get("latency_ms"),
                "redis_ok": sup["redis"].get("ok", False),
                "cluster_up": sup["cluster_summary"]["up"],
                "cluster_total": sup["cluster_summary"]["total"],
            },
            "charts": {
                "by_status": by_status,
                "by_rule": by_rule,
                "score_distribution": score_buckets,
            },
            "recent_alerts": recent_alerts,
            "engines": {
                "redpanda": {"ok": sup["redpanda"].get("ok", False), "latency_ms": sup["redpanda"].get("latency_ms")},
                "mongodb": {"ok": sup["mongodb"].get("ok", False), "latency_ms": sup["mongodb"].get("latency_ms")},
                "cassandra": {"ok": sup["cassandra"].get("ok", False), "latency_ms": sup["cassandra"].get("latency_ms")},
                "redis": {"ok": sup["redis"].get("ok", False), "latency_ms": sup["redis"].get("latency_ms")},
                "neo4j": {"ok": sup["neo4j"].get("ok", False), "latency_ms": sup["neo4j"].get("latency_ms")},
                "postgres": {"ok": sup["postgres"].get("ok", False), "latency_ms": sup["postgres"].get("latency_ms")},
            },
        }

    # -------------------------------------------------------------------------
    # Vue 2 : Centre d'investigation (MongoDB)
    # -------------------------------------------------------------------------
    def list_alerts(
        self,
        status: str | None = None,
        rule: str | None = None,
        min_score: float | None = None,
        search: str | None = None,
        page: int = 1,
        page_size: int = 20,
    ) -> dict[str, Any]:
        router = self._mongo_router()
        try:
            query: dict[str, Any] = {}
            if status and status != "ALL":
                query["status"] = status
            if rule and rule != "ALL":
                query["triggered_rules.rule_code"] = rule
            if min_score is not None and min_score > 0:
                query["risk_score"] = {"$gte": float(min_score)}
            if search and search.strip():
                s = search.strip()
                query["$or"] = [
                    {"account_id": {"$regex": s, "$options": "i"}},
                    {"tx_id": {"$regex": s, "$options": "i"}},
                    {"alert_id": {"$regex": s, "$options": "i"}},
                    {"customer_id": {"$regex": s, "$options": "i"}},
                ]

            skip = max(0, (page - 1) * page_size)

            def _fetch(db: Any) -> dict[str, Any]:
                total = db["fraud_alerts"].count_documents(query)
                items = list(
                    db["fraud_alerts"]
                    .find(query)
                    .sort([("risk_score", -1), ("created_at", -1)])
                    .skip(skip)
                    .limit(page_size)
                )
                return {"total": total, "items": [_serialize_mongo(it) for it in items]}

            res = router.execute_with_failover(_fetch, max_wait_s=4.0)
            return {
                "ok": True,
                "page": page,
                "page_size": page_size,
                "total": res["total"],
                "items": res["items"],
            }
        except Exception as exc:
            return {"ok": False, "error": str(exc), "total": 0, "items": []}

    def get_alert_detail(self, alert_id: str) -> dict[str, Any]:
        router = self._mongo_router()
        try:
            def _fetch(db: Any) -> dict[str, Any] | None:
                alert = db["fraud_alerts"].find_one({"alert_id": alert_id})
                if not alert:
                    return None
                customer = db["customers"].find_one({"customer_id": alert.get("customer_id")})
                logs = list(
                    db["analyst_audit_logs"]
                    .find({"alert_id": alert_id})
                    .sort("created_at", -1)
                    .limit(30)
                )
                return {
                    "alert": _serialize_mongo(alert),
                    "customer": _serialize_mongo(customer) if customer else None,
                    "audit_logs": [_serialize_mongo(lg) for lg in logs],
                }

            res = router.execute_with_failover(_fetch, max_wait_s=4.0)
            if res is None:
                return {"ok": False, "not_found": True, "error": f"Alerte {alert_id} introuvable"}
            return {"ok": True, **res}
        except Exception as exc:
            return {"ok": False, "error": str(exc)}

    def apply_alert_action(
        self,
        alert_id: str,
        new_status: str,
        analyst: str,
        comment: str,
        blacklist_account: bool = False,
        blacklist_device: bool = False,
    ) -> dict[str, Any]:
        valid_statuses = {"OPEN", "INVESTIGATING", "CONFIRMED_FRAUD", "FALSE_POSITIVE"}
        if new_status not in valid_statuses:
            return {"ok": False, "error": f"Statut invalide: {new_status}"}

        now = datetime.now(UTC)
        router = self._mongo_router()
        try:
            def _update(db: Any) -> dict[str, Any] | None:
                alert = db["fraud_alerts"].find_one({"alert_id": alert_id})
                if not alert:
                    return None
                prev_status = alert.get("status")
                history_entry = {
                    "status": new_status,
                    "changed_by": analyst or "analyst-web",
                    "changed_at": now,
                    "note": (comment or f"Transition {prev_status} -> {new_status}")[:300],
                }
                db["fraud_alerts"].update_one(
                    {"alert_id": alert_id},
                    {
                        "$set": {"status": new_status, "updated_at": now},
                        "$push": {"status_history": {"$each": [history_entry], "$slice": -50}},
                    },
                )
                log_doc = {
                    "log_id": f"LOG-{alert_id}-{uuid.uuid4().hex[:8].upper()}",
                    "alert_id": alert_id,
                    "action": f"STATUS_{new_status}",
                    "actor": analyst or "analyst-web",
                    "details": {
                        "previous_status": prev_status,
                        "new_status": new_status,
                        "comment": comment or "",
                        "blacklist_account": blacklist_account,
                        "blacklist_device": blacklist_device,
                    },
                    "created_at": now,
                }
                db["analyst_audit_logs"].insert_one(log_doc)
                updated = db["fraud_alerts"].find_one({"alert_id": alert_id})
                return {
                    "alert": _serialize_mongo(updated),
                    "audit_log": _serialize_mongo(log_doc),
                }

            res = router.execute_with_failover(_update, max_wait_s=5.0)
            if res is None:
                return {"ok": False, "not_found": True, "error": f"Alerte {alert_id} introuvable"}

            # Actions optionnelles de mise en blacklist (Redis SET permanent + Neo4j)
            bl_applied: list[str] = []
            acc_id = res["alert"].get("account_id")
            dev_id = (res["alert"].get("transaction_snapshot") or {}).get("device_id")

            if (blacklist_account and acc_id) or (blacklist_device and dev_id):
                try:
                    r = self._get_redis_client()
                    if blacklist_account and acc_id:
                        r.sadd("blacklist:accounts", acc_id)
                        bl_applied.append(f"redis:blacklist:accounts:{acc_id}")
                    if blacklist_device and dev_id:
                        r.sadd("blacklist:devices", dev_id)
                        bl_applied.append(f"redis:blacklist:devices:{dev_id}")
                except Exception:
                    pass

                if blacklist_account and acc_id:
                    try:
                        with self._get_neo4j_driver().session() as session:
                            session.run(
                                "MATCH (a:Account {account_id: $acc}) SET a.status = 'BLACKLISTED'",
                                acc=acc_id,
                            ).consume()
                        bl_applied.append(f"neo4j:Account:{acc_id}=BLACKLISTED")
                    except Exception:
                        pass

            return {"ok": True, **res, "blacklisted": bl_applied}
        except Exception as exc:
            return {"ok": False, "error": str(exc)}

    def list_audit_logs(self, limit: int = 50) -> dict[str, Any]:
        router = self._mongo_router()
        try:
            def _fetch(db: Any) -> list[dict[str, Any]]:
                rows = list(db["analyst_audit_logs"].find({}).sort("created_at", -1).limit(limit))
                return [_serialize_mongo(r) for r in rows]

            return {"ok": True, "items": router.execute_with_failover(_fetch, max_wait_s=3.0)}
        except Exception as exc:
            return {"ok": False, "error": str(exc), "items": []}

    # -------------------------------------------------------------------------
    # Vue 3 : Explorateur de Graphe Neo4j
    # -------------------------------------------------------------------------
    def get_graph_samples(self) -> dict[str, Any]:
        samples: list[dict[str, str]] = []
        router = self._mongo_router()
        try:
            def _q(db: Any) -> list[dict[str, str]]:
                out: list[dict[str, str]] = []
                for code, label in [
                    ("CIRCULAR_FRAUD_RING", "Anneau circulaire"),
                    ("MULE_SHARED_DEVICE", "Réseau de mules"),
                    ("PROXIMITY_BLACKLISTED", "Contagion blacklist"),
                ]:
                    docs = list(
                        db["fraud_alerts"]
                        .find({"triggered_rules.rule_code": code}, {"account_id": 1, "risk_score": 1})
                        .sort("risk_score", -1)
                        .limit(2)
                    )
                    for d in docs:
                        out.append(
                            {
                                "account_id": d["account_id"],
                                "tag": label,
                                "rule_code": code,
                            }
                        )
                return out

            samples = router.execute_with_failover(_q, max_wait_s=3.0)
        except Exception:
            pass

        if not samples:
            try:
                with self._get_neo4j_driver().session() as session:
                    recs = session.run(
                        "MATCH (a:Account)-[:TRANSFERRED]->() RETURN DISTINCT a.account_id AS acc LIMIT 5"
                    ).data()
                    samples = [{"account_id": r["acc"], "tag": "Transfert", "rule_code": "TRANSFERRED"} for r in recs]
            except Exception:
                pass
        return {"ok": True, "samples": samples}

    def explore_account_graph(self, account_id: str, depth: int = 2) -> dict[str, Any]:
        depth = max(1, min(3, depth))
        cypher = (
            f"MATCH (root:Account {{account_id: $account_id}})\n"
            f"OPTIONAL MATCH p = (root)-[r:TRANSFERRED|USED_DEVICE|CONNECTED_FROM|PAID_AT*1..{depth}]-(n)\n"
            f"WITH root, collect(DISTINCT p)[0..60] AS paths\n"
            f"RETURN root, paths"
        )
        t0 = time.perf_counter()
        try:
            drv = self._get_neo4j_driver()
            with drv.session() as session:
                rec = session.run(cypher, account_id=account_id).single()
                elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)
                if rec is None or rec["root"] is None:
                    return {
                        "ok": True,
                        "found": False,
                        "account_id": account_id,
                        "nodes": [],
                        "edges": [],
                        "cypher": cypher,
                        "elapsed_ms": elapsed_ms,
                    }

                nodes_map: dict[str, dict[str, Any]] = {}
                edges_map: dict[str, dict[str, Any]] = {}

                def _add_node(node: Any) -> str:
                    labels = list(node.labels)
                    props = dict(node)
                    lbl = labels[0] if labels else "Node"
                    if lbl == "Account":
                        nid = f"Account:{props.get('account_id')}"
                        display = props.get("account_id", nid)
                        status = props.get("status", "ACTIVE")
                        group = "Blacklisted" if status == "BLACKLISTED" else "Account"
                    elif lbl == "Device":
                        nid = f"Device:{props.get('device_id')}"
                        display = props.get("device_id", nid)
                        group = "Device"
                    elif lbl == "IP":
                        nid = f"IP:{props.get('address')}"
                        display = props.get("address", nid)
                        group = "ProxyIP" if props.get("is_proxy") else "IP"
                    elif lbl == "Merchant":
                        nid = f"Merchant:{props.get('merchant_id')}"
                        display = props.get("name") or props.get("merchant_id", nid)
                        group = "Merchant"
                    else:
                        nid = str(node.element_id)
                        display = str(props)
                        group = lbl

                    if nid not in nodes_map:
                        nodes_map[nid] = {
                            "id": nid,
                            "label": display,
                            "type": group,
                            "is_root": props.get("account_id") == account_id,
                            "props": props,
                        }
                    return nid

                _add_node(rec["root"])
                for path in rec["paths"] or []:
                    if path is None:
                        continue
                    for node in path.nodes:
                        _add_node(node)
                    for rel in path.relationships:
                        src_id = _add_node(rel.start_node)
                        dst_id = _add_node(rel.end_node)
                        eid = str(rel.element_id)
                        props = dict(rel)
                        label = rel.type
                        if "amount" in props:
                            label = f"{rel.type} ({props['amount']} €)"
                        edges_map[eid] = {
                            "id": eid,
                            "source": src_id,
                            "target": dst_id,
                            "type": rel.type,
                            "label": label,
                            "props": props,
                        }

                return {
                    "ok": True,
                    "found": True,
                    "account_id": account_id,
                    "nodes": list(nodes_map.values()),
                    "edges": list(edges_map.values()),
                    "cypher": cypher,
                    "elapsed_ms": elapsed_ms,
                }
        except Exception as exc:
            return {"ok": False, "error": str(exc), "cypher": cypher, "nodes": [], "edges": []}

    # -------------------------------------------------------------------------
    # Vue 4 : Simulateur Redpanda & DLQ
    # -------------------------------------------------------------------------
    def simulate_scenario(
        self,
        scenario: str,
        account_id: str | None = None,
        amount: float = 120.0,
        channel: str = "CARD",
        city: str = "Paris",
        country: str = "FR",
    ) -> dict[str, Any]:
        acc = (account_id or f"SIM-ACC-{uuid.uuid4().hex[:6].upper()}").strip()
        cust = f"CUST-SIM-{acc[-4:]}"
        now_ms = int(time.time() * 1000)
        ip_token = uuid.uuid4().int
        sim_device_id = f"DEV-SIM-{uuid.uuid4().hex[:12].upper()}"
        sim_merchant_id = f"MRC-SIM-{uuid.uuid4().hex[:12].upper()}"
        sim_ip_address = (
            f"172.{16 + ((ip_token >> 24) % 16)}."
            f"{(ip_token >> 8) % 256}.{ip_token % 254 + 1}"
        )

        city_coords = {
            "Paris": (48.8566, 2.3522, "FR"),
            "Casablanca": (33.5731, -7.5898, "MA"),
            "New York": (40.7128, -74.0060, "US"),
            "Tokyo": (35.6762, 139.6503, "JP"),
            "London": (51.5072, -0.1276, "GB"),
        }
        lat, lon, default_cty = city_coords.get(city, (48.8566, 2.3522, country))
        cty = (country or default_cty).upper()[:2]

        def _make_tx(
            *,
            a_id: str,
            amt: float,
            ts_ms: int,
            ch: str = channel,
            c_name: str = city,
            c_code: str = cty,
            c_lat: float = lat,
            c_lon: float = lon,
            counterparty: str | None = None,
            ev_type: str = "PAYMENT",
            dev_id: str | None = None,
            ip: str | None = None,
        ) -> dict[str, Any]:
            return {
                "tx_id": str(uuid.uuid4()),
                "event_type": ev_type,
                "account_id": a_id,
                "counterparty_account_id": counterparty,
                "customer_id": cust,
                "merchant_id": None if counterparty else sim_merchant_id,
                "merchant_category": None if counterparty else "ECOMMERCE",
                "device_id": dev_id or sim_device_id,
                "ip_address": ip or sim_ip_address,
                "amount": round(float(amt), 2),
                "currency": "EUR",
                "channel": ch,
                "location": {"city": c_name, "country": c_code, "lat": c_lat, "lon": c_lon},
                "timestamp": datetime.fromtimestamp(ts_ms / 1000.0, tz=UTC).isoformat().replace("+00:00", "Z"),
                "timestamp_ms": ts_ms,
                "produced_at_ms": int(time.time() * 1000),
            }

        messages: list[tuple[str, bytes]] = []
        tx_ids: list[str] = []

        if scenario == "LEGIT":
            tx = _make_tx(a_id=acc, amt=amount, ts_ms=now_ms)
            tx_ids.append(tx["tx_id"])
            messages.append((acc, json.dumps(tx).encode("utf-8")))
        elif scenario == "CARDING":
            for i in range(8):
                tx = _make_tx(a_id=acc, amt=round(25.0 + i * 3.5, 2), ts_ms=now_ms + i * 3000, ch="CARD")
                tx_ids.append(tx["tx_id"])
                messages.append((acc, json.dumps(tx).encode("utf-8")))
        elif scenario == "IMPOSSIBLE_TRAVEL":
            t1 = _make_tx(
                a_id=acc, amt=85.0, ts_ms=now_ms,
                c_name="Casablanca", c_code="MA", c_lat=33.5731, c_lon=-7.5898,
            )
            t2 = _make_tx(
                a_id=acc, amt=650.0, ts_ms=now_ms + 8 * 60_000,
                c_name="New York", c_code="US", c_lat=40.7128, c_lon=-74.0060,
            )
            tx_ids.extend([t1["tx_id"], t2["tx_id"]])
            messages.append((acc, json.dumps(t1).encode("utf-8")))
            messages.append((acc, json.dumps(t2).encode("utf-8")))
        elif scenario == "CIRCULAR_RING":
            tag = uuid.uuid4().hex[:5].upper()
            ring = [f"SIM-R{tag}-{i}" for i in range(4)]
            amt_ring = 4200.0
            for i in range(4):
                src, dst = ring[i], ring[(i + 1) % 4]
                tx = _make_tx(
                    a_id=src, amt=amt_ring, ts_ms=now_ms + i * 45_000,
                    ch="TRANSFER", ev_type="TRANSFER", counterparty=dst,
                )
                tx_ids.append(tx["tx_id"])
                messages.append((src, json.dumps(tx).encode("utf-8")))
                amt_ring *= 0.97
        elif scenario == "CORRUPT_DLQ":
            messages.append(("CORRUPT", b'{"tx_id":"SIM-CORRUPT", invalid_json'))
        else:
            return {"ok": False, "error": f"Scénario inconnu: {scenario}"}

        try:
            producer = make_producer(self.settings, client_id="webapp-simulator")
            for k, v in messages:
                producer.produce(self.settings.topic_raw, key=k.encode("utf-8"), value=v)
            producer.flush(timeout=10.0)
            return {
                "ok": True,
                "scenario": scenario,
                "published_count": len(messages),
                "topic": self.settings.topic_raw,
                "tx_ids": tx_ids,
                "account_id": acc,
            }
        except Exception as exc:
            return {"ok": False, "error": str(exc)}

    def drain_pipeline_once(self, idle_stop: float = 2.0) -> dict[str, Any]:
        """Exécute un cycle court du pipeline Redpanda → NoSQL → Scoring → MongoDB."""
        with self._pipeline_lock:
            if self._pipeline_running:
                return {"ok": False, "error": "Un traitement est déjà en cours."}
            self._pipeline_running = True

        try:
            from src.consumers.run_all import run_pipeline

            out = run_pipeline(idle_stop=idle_stop, include_postgres=False, batch_size=50)
            self._last_pipeline_run = out
            return {"ok": True, **out}
        except Exception as exc:
            return {"ok": False, "error": str(exc)}
        finally:
            with self._pipeline_lock:
                self._pipeline_running = False

    def get_recent_dlq(self, limit: int = 15) -> dict[str, Any]:
        try:
            c = make_consumer(self.settings, group_id=f"webapp-dlq-peek-{uuid.uuid4().hex[:6]}")
            try:
                md = c.list_topics(self.settings.topic_dlq, timeout=2.0)
                if self.settings.topic_dlq not in md.topics:
                    return {"ok": True, "items": []}
                parts = list(md.topics[self.settings.topic_dlq].partitions.keys())
                tps = []
                for p in parts:
                    tp = TopicPartition(self.settings.topic_dlq, p)
                    low, high = c.get_watermark_offsets(tp, timeout=2.0)
                    start = max(low, high - limit)
                    tps.append(TopicPartition(self.settings.topic_dlq, p, start))
                c.assign(tps)
                items: list[dict[str, Any]] = []
                deadline = time.monotonic() + 1.5
                while time.monotonic() < deadline and len(items) < limit:
                    msg = c.poll(0.15)
                    if msg is None:
                        continue
                    if msg.error():
                        if msg.error().code() == KafkaError._PARTITION_EOF:
                            break
                        continue
                    try:
                        items.append(json.loads(msg.value().decode("utf-8", errors="replace")))
                    except Exception:
                        items.append({"raw_payload": msg.value().decode("utf-8", errors="replace")})
                items.reverse()
                return {"ok": True, "items": items[:limit]}
            finally:
                c.close()
        except Exception as exc:
            return {"ok": False, "error": str(exc), "items": []}

    # -------------------------------------------------------------------------
    # Vue 5 : Benchmarks
    # -------------------------------------------------------------------------
    def get_benchmarks(self) -> dict[str, Any]:
        summary_path = BENCH_RESULTS_DIR / "summary.json"
        md_path = BENCH_RESULTS_DIR / "summary.md"
        plots_dir = BENCH_RESULTS_DIR / "plots"

        summary: dict[str, Any] = {}
        if summary_path.exists():
            summary = json.loads(summary_path.read_text(encoding="utf-8"))
        summary_md = md_path.read_text(encoding="utf-8") if md_path.exists() else ""
        plots = sorted(p.name for p in plots_dir.glob("*.png")) if plots_dir.exists() else []
        return {
            "ok": bool(summary),
            "summary": summary,
            "summary_md": summary_md,
            "plots": [f"/plots/{name}" for name in plots],
        }
