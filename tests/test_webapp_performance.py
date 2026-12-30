from __future__ import annotations

import time

from src.common import mongo_client
from src.config.settings import get_settings
from webapp import services as service_module
from webapp.services import PolyglotService


def test_windows_mongo_router_skips_docker_dns_lookup(monkeypatch) -> None:
    monkeypatch.setattr(mongo_client.sys, "platform", "win32")

    def unexpected_lookup(*args, **kwargs):
        raise AssertionError(f"Unexpected DNS lookup: {args}, {kwargs}")

    monkeypatch.setattr(mongo_client.socket, "getaddrinfo", unexpected_lookup)

    assert mongo_client._can_resolve_internal_rs() is False


def test_service_reuses_clients_and_configures_fast_redis_probe(monkeypatch) -> None:
    settings = get_settings()
    created: dict[str, list[object]] = {"mongo": [], "redis": [], "neo4j": [], "cassandra": []}
    redis_options: list[dict[str, object]] = []

    def create_mongo(actual_settings):
        assert actual_settings is settings
        client = object()
        created["mongo"].append(client)
        return client

    def create_redis(actual_settings, **kwargs):
        assert actual_settings is settings
        client = object()
        created["redis"].append(client)
        redis_options.append(kwargs)
        return client

    def create_neo4j(actual_settings):
        assert actual_settings is settings
        client = object()
        created["neo4j"].append(client)
        return client

    def create_cassandra(actual_settings):
        assert actual_settings is settings
        cluster, session = object(), object()
        created["cassandra"].append((cluster, session))
        return cluster, session

    monkeypatch.setattr(service_module, "MongoReplicaRouter", create_mongo)
    monkeypatch.setattr(service_module, "connect_redis", create_redis)
    monkeypatch.setattr(service_module, "connect_neo4j", create_neo4j)
    monkeypatch.setattr(service_module, "connect_cassandra", create_cassandra)
    service = PolyglotService(settings)

    assert service._mongo_router() is service._mongo_router()
    assert service._get_redis_client() is service._get_redis_client()
    assert service._get_redis_client(probe=True) is service._get_redis_client(probe=True)
    assert service._get_neo4j_driver() is service._get_neo4j_driver()
    first_connection = service._get_cassandra_connection()
    second_connection = service._get_cassandra_connection()
    assert first_connection[0] is second_connection[0]
    assert first_connection[1] is second_connection[1]
    assert len(created["mongo"]) == 1
    assert len(created["redis"]) == 2
    assert len(created["neo4j"]) == 1
    assert len(created["cassandra"]) == 1
    assert redis_options[1] == {
        "socket_connect_timeout": 1.5,
        "socket_timeout": 1.5,
        "retry_on_timeout": False,
        "max_retries": 0,
    }


def test_dashboard_cache_expires_and_returns_isolated_values(monkeypatch) -> None:
    service = PolyglotService(get_settings())
    calls = 0

    def build_dashboard():
        nonlocal calls
        calls += 1
        return {"calls": calls}

    monkeypatch.setattr(service, "_build_dashboard", build_dashboard)

    first = service.get_dashboard()
    first["calls"] = -1
    assert service.get_dashboard() == {"calls": 1}
    service._response_cache["dashboard"] = (
        time.monotonic() - service_module.RESPONSE_CACHE_TTL_SECONDS,
        {"calls": 1},
    )
    assert service.get_dashboard() == {"calls": 2}
    assert calls == 2
