"""Client Neo4j (Bolt)."""

from __future__ import annotations

from neo4j import Driver, GraphDatabase

from src.config.settings import Settings


def connect_neo4j(settings: Settings) -> Driver:
    return GraphDatabase.driver(
        settings.neo4j_uri,
        auth=(settings.neo4j_user, settings.neo4j_password),
        max_connection_pool_size=20,
        connection_timeout=10,
    )
