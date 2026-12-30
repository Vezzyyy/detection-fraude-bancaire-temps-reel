"""Client Apache Cassandra (via `scylla-driver` compatible Python 3.15)."""

from __future__ import annotations

from cassandra import ConsistencyLevel
from cassandra.cluster import Cluster, Session
from cassandra.policies import DCAwareRoundRobinPolicy, RetryPolicy

from src.config.settings import Settings

CONSISTENCY_MAP: dict[str, int] = {
    "ANY": ConsistencyLevel.ANY,
    "ONE": ConsistencyLevel.ONE,
    "TWO": ConsistencyLevel.TWO,
    "QUORUM": ConsistencyLevel.QUORUM,
    "LOCAL_QUORUM": ConsistencyLevel.LOCAL_QUORUM,
    "ALL": ConsistencyLevel.ALL,
}


def connect_cassandra(
    settings: Settings,
    keyspace: str | None = None,
    protocol_version: int = 4,
) -> tuple[Cluster, Session]:
    """Ouvre une session Cassandra configurée avec load balancing local DC."""
    cluster = Cluster(
        contact_points=settings.cassandra_hosts,
        port=settings.cassandra_port,
        load_balancing_policy=DCAwareRoundRobinPolicy(local_dc=settings.cassandra_dc),
        default_retry_policy=RetryPolicy(),
        protocol_version=protocol_version,
        connect_timeout=10,
    )
    session = cluster.connect(keyspace or settings.cassandra_keyspace)
    session.default_timeout = 15.0
    return cluster, session


def get_consistency_level(name: str) -> int:
    key = name.upper()
    if key not in CONSISTENCY_MAP:
        raise ValueError(f"Niveau de cohérence inconnu: {name} (attendu: {list(CONSISTENCY_MAP)})")
    return CONSISTENCY_MAP[key]
