"""Configuration centralisée chargée depuis `.env` et variables d'environnement."""

from __future__ import annotations

import os
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[2]
load_dotenv(PROJECT_ROOT / ".env", override=False)


def _env_str(key: str, default: str) -> str:
    return os.getenv(key, default)


def _env_int(key: str, default: int) -> int:
    return int(os.getenv(key, str(default)))


def _env_float(key: str, default: float) -> float:
    return float(os.getenv(key, str(default)))


@dataclass(frozen=True)
class Settings:
    # Redpanda
    redpanda_bootstrap: str
    topic_raw: str
    topic_alerts: str
    topic_dlq: str

    # MongoDB Replica Set
    mongo_rs_name: str
    mongo_db: str
    mongo_user: str
    mongo_password: str
    mongo_ports: tuple[int, int, int]
    mongo_uri: str
    mongo_uri_internal: str
    mongo_audit_ttl_seconds: int

    # Cassandra
    cassandra_hosts: list[str]
    cassandra_port: int
    cassandra_dc: str
    cassandra_keyspace: str
    cassandra_rf: int
    cassandra_default_ttl_seconds: int
    cassandra_salt_buckets: int

    # Redis
    redis_host: str
    redis_port: int
    redis_password: str
    redis_dedup_ttl_seconds: int
    redis_vel_ttl_seconds: int
    redis_state_ttl_seconds: int
    redis_hll_ttl_seconds: int

    # Neo4j
    neo4j_uri: str
    neo4j_user: str
    neo4j_password: str

    # PostgreSQL (benchmark only)
    postgres_host: str
    postgres_port: int
    postgres_db: str
    postgres_user: str
    postgres_password: str

    # Scoring & thresholds
    score_alert_threshold: int
    velocity_window_ms: int
    velocity_max_count: int
    velocity_sum_window_ms: int
    velocity_max_sum: float
    impossible_travel_kmh: float
    ring_window_ms: int

    # Pipeline
    max_retries: int
    retry_backoff_ms: int
    log_level: str

    @property
    def postgres_dsn(self) -> str:
        return (
            f"host={self.postgres_host} port={self.postgres_port} "
            f"dbname={self.postgres_db} user={self.postgres_user} "
            f"password={self.postgres_password}"
        )

    @property
    def data_dir(self) -> Path:
        return PROJECT_ROOT / "data"


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings(
        redpanda_bootstrap=_env_str("REDPANDA_BOOTSTRAP_HOST", "localhost:19092"),
        topic_raw=_env_str("REDPANDA_TOPIC_RAW", "transactions.raw"),
        topic_alerts=_env_str("REDPANDA_TOPIC_ALERTS", "fraud.alerts"),
        topic_dlq=_env_str("REDPANDA_TOPIC_DLQ", "transactions.dlq"),
        mongo_rs_name=_env_str("MONGO_RS_NAME", "rs0"),
        mongo_db=_env_str("MONGO_DB", "fraud_detection"),
        mongo_user=_env_str("MONGO_ROOT_USER", "fraud_admin"),
        mongo_password=_env_str("MONGO_ROOT_PASSWORD", "fraud_mongo_local_pwd_change_me"),
        mongo_ports=(
            _env_int("MONGO_PORT_1", 27027),
            _env_int("MONGO_PORT_2", 27028),
            _env_int("MONGO_PORT_3", 27029),
        ),
        mongo_uri=_env_str(
            "MONGO_URI",
            "mongodb://fraud_admin:fraud_mongo_local_pwd_change_me@localhost:27027,localhost:27028,localhost:27029/fraud_detection?authSource=admin&replicaSet=rs0&retryWrites=true&w=majority",
        ),
        mongo_uri_internal=_env_str(
            "MONGO_URI_INTERNAL",
            "mongodb://fraud_admin:fraud_mongo_local_pwd_change_me@mongo-1:27017,mongo-2:27017,mongo-3:27017/fraud_detection?authSource=admin&replicaSet=rs0&retryWrites=true&w=majority",
        ),
        mongo_audit_ttl_seconds=_env_int("MONGO_AUDIT_TTL_SECONDS", 604800),
        cassandra_hosts=[
            h.strip() for h in _env_str("CASSANDRA_HOSTS", "localhost").split(",") if h.strip()
        ],
        cassandra_port=_env_int("CASSANDRA_PORT", 9042),
        cassandra_dc=_env_str("CASSANDRA_DC", "dc1"),
        cassandra_keyspace=_env_str("CASSANDRA_KEYSPACE", "fraud_ks"),
        cassandra_rf=_env_int("CASSANDRA_REPLICATION_FACTOR", 1),
        cassandra_default_ttl_seconds=_env_int("CASSANDRA_DEFAULT_TTL_SECONDS", 7776000),
        cassandra_salt_buckets=_env_int("CASSANDRA_SALT_BUCKETS", 8),
        redis_host=_env_str("REDIS_HOST", "localhost"),
        redis_port=_env_int("REDIS_PORT", 6379),
        redis_password=_env_str("REDIS_PASSWORD", "fraud_redis_local_pwd_change_me"),
        redis_dedup_ttl_seconds=_env_int("REDIS_DEDUP_TTL_SECONDS", 86400),
        redis_vel_ttl_seconds=_env_int("REDIS_VEL_TTL_SECONDS", 900),
        redis_state_ttl_seconds=_env_int("REDIS_STATE_TTL_SECONDS", 604800),
        redis_hll_ttl_seconds=_env_int("REDIS_HLL_TTL_SECONDS", 86400),
        neo4j_uri=_env_str("NEO4J_URI", "bolt://localhost:7689"),
        neo4j_user=_env_str("NEO4J_USER", "neo4j"),
        neo4j_password=_env_str("NEO4J_PASSWORD", "fraud_neo4j_local_pwd_change_me"),
        postgres_host=_env_str("POSTGRES_HOST", "localhost"),
        postgres_port=_env_int("POSTGRES_PORT", 5432),
        postgres_db=_env_str("POSTGRES_DB", "fraud_bench"),
        postgres_user=_env_str("POSTGRES_USER", "fraud_pg"),
        postgres_password=_env_str("POSTGRES_PASSWORD", "fraud_pg_local_pwd_change_me"),
        score_alert_threshold=_env_int("FRAUD_SCORE_ALERT_THRESHOLD", 50),
        velocity_window_ms=_env_int("FRAUD_VELOCITY_WINDOW_MS", 60000),
        velocity_max_count=_env_int("FRAUD_VELOCITY_MAX_COUNT", 5),
        velocity_sum_window_ms=_env_int("FRAUD_VELOCITY_SUM_WINDOW_MS", 300000),
        velocity_max_sum=_env_float("FRAUD_VELOCITY_MAX_SUM", 3000.0),
        impossible_travel_kmh=_env_float("FRAUD_IMPOSSIBLE_TRAVEL_KMH", 900.0),
        ring_window_ms=_env_int("FRAUD_RING_WINDOW_MS", 3600000),
        max_retries=_env_int("PIPELINE_MAX_RETRIES", 3),
        retry_backoff_ms=_env_int("PIPELINE_RETRY_BACKOFF_MS", 200),
        log_level=_env_str("LOG_LEVEL", "INFO"),
    )
