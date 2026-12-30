"""Tests unitaires et d'intégration : Lua Redis, géo Haversine, salting et règles de scoring."""

from __future__ import annotations

import uuid
from concurrent.futures import ThreadPoolExecutor
from time import time

from src.common.geo import haversine_km, travel_speed_kmh
from src.common.hashing import compute_salt_bucket
from src.common.redis_client import connect_redis, load_lua_script
from src.common.schemas import Location, TransactionEvent
from src.config.settings import get_settings
from src.consumers.redis_consumer import ingest_tx_redis
from src.scoring.rules import evaluate_rules


def test_haversine_paris_new_york() -> None:
    d = haversine_km(48.8566, 2.3522, 40.7128, -74.0060)
    assert 5800 < d < 5900


def test_impossible_travel_speed() -> None:
    dist, speed = travel_speed_kmh(
        33.5731, -7.5898, 1_000_000,
        40.7128, -74.0060, 1_000_000 + 10 * 60_000,  # 10 min
    )
    assert dist > 5500
    assert speed > 30_000


def test_salt_bucket_deterministic_and_bounded() -> None:
    tx_id = str(uuid.uuid4())
    b1 = compute_salt_bucket(tx_id, 8)
    b2 = compute_salt_bucket(tx_id, 8)
    assert b1 == b2
    assert 0 <= b1 < 8
    buckets = {compute_salt_bucket(str(uuid.uuid4()), 8) for _ in range(200)}
    assert len(buckets) == 8


def test_redis_lua_velocity_dedup_hll_and_travel() -> None:
    settings = get_settings()
    r = connect_redis(settings)
    script = load_lua_script(r, "process_tx.lua")
    tag = uuid.uuid4().hex[:8]
    acc = f"TEST-ACC-{tag}"
    ip = f"10.20.{uuid.uuid4().int % 200}.{uuid.uuid4().int % 200}"
    created_txs: list[str] = []

    try:
        base_ms = 1_766_400_000_000
        # 6 transactions en 25s -> doit déclencher vel_count == 6 (> 5)
        last_feats = {}
        for i in range(6):
            tx_id = str(uuid.uuid4())
            created_txs.append(tx_id)
            ev = TransactionEvent(
                tx_id=tx_id,
                event_type="PAYMENT",
                account_id=acc,
                customer_id=f"TEST-CUST-{tag}",
                device_id=f"TEST-DEV-{i % 4}",
                ip_address=ip,
                amount=50.0,
                currency="EUR",
                channel="CARD",
                location=Location(city="Paris", country="FR", lat=48.8566, lon=2.3522),
                timestamp="2026-12-22T10:00:00Z",
                timestamp_ms=base_ms + i * 5000,
            )
            last_feats = ingest_tx_redis(script, settings, ev)
            assert last_feats["duplicate"] is False

        assert last_feats["vel_count"] == 6
        assert abs(last_feats["vel_sum"] - 300.0) < 0.01
        assert last_feats["hll_devices"] == 4

        # Rejeu du même tx_id -> duplicate == True, aucun double-comptage
        replay_ev = TransactionEvent(
            tx_id=created_txs[0],
            event_type="PAYMENT",
            account_id=acc,
            customer_id=f"TEST-CUST-{tag}",
            device_id="TEST-DEV-0",
            ip_address=ip,
            amount=50.0,
            currency="EUR",
            channel="CARD",
            location=Location(city="Paris", country="FR", lat=48.8566, lon=2.3522),
            timestamp="2026-12-22T10:00:00Z",
            timestamp_ms=base_ms,
        )
        dup_feats = ingest_tx_redis(script, settings, replay_ev)
        assert dup_feats["duplicate"] is True
        assert r.zcard(f"vel:{acc}") == 6
        assert r.hget(f"acct:state:{acc}", "tx_count") == "6"

        # Voyage impossible : Paris -> New York en 10 minutes
        tx_ny = str(uuid.uuid4())
        created_txs.append(tx_ny)
        ev_ny = TransactionEvent(
            tx_id=tx_ny,
            event_type="PAYMENT",
            account_id=acc,
            customer_id=f"TEST-CUST-{tag}",
            device_id="TEST-DEV-0",
            ip_address=ip,
            amount=200.0,
            currency="EUR",
            channel="CARD",
            location=Location(city="New York", country="US", lat=40.7128, lon=-74.0060),
            timestamp="2026-12-22T10:10:25Z",
            timestamp_ms=base_ms + 25_000 + 600_000,
        )
        travel_feats = ingest_tx_redis(script, settings, ev_ny)
        assert travel_feats["dist_km"] > 5500
        assert travel_feats["speed_kmh"] > settings.impossible_travel_kmh

        score, rules = evaluate_rules(settings, travel_feats, None, {}, None)
        codes = {rule.rule_code for rule in rules}
        assert "IMPOSSIBLE_TRAVEL" in codes
        assert score >= settings.score_alert_threshold
    finally:
        keys = [
            f"vel:{acc}",
            f"hll:devices:{acc}",
            f"hll:accounts:{ip}",
            f"acct:state:{acc}",
            *[f"dedup:{t}" for t in created_txs],
            *[f"tx:feat:{t}" for t in created_txs],
        ]
        r.delete(*keys)
        r.close()


def test_redis_lua_velocity_is_atomic_under_concurrent_replays() -> None:
    settings = get_settings()
    r = connect_redis(settings)
    script = load_lua_script(r, "process_tx.lua")
    tag = uuid.uuid4().hex[:8]
    account = f"TEST-CONCURRENT-{tag}"
    ip = f"192.0.2.{uuid.uuid4().int % 254 + 1}"
    timestamp_ms = int(time() * 1000)
    events = [
        TransactionEvent(
            tx_id=str(uuid.uuid4()),
            event_type="PAYMENT",
            account_id=account,
            customer_id=f"TEST-CUST-{tag}",
            device_id=f"TEST-DEVICE-{i}",
            ip_address=ip,
            amount=1.0,
            currency="EUR",
            channel="CARD",
            location=Location(city="Paris", country="FR", lat=48.8566, lon=2.3522),
            timestamp="2026-12-23T10:00:00Z",
            timestamp_ms=timestamp_ms,
        )
        for i in range(32)
    ]
    try:
        with ThreadPoolExecutor(max_workers=16) as pool:
            results = list(pool.map(lambda ev: ingest_tx_redis(script, settings, ev), events * 2))

        new_results = [result for result in results if not result["duplicate"]]
        duplicate_results = [result for result in results if result["duplicate"]]
        assert len(new_results) == len(events)
        assert len(duplicate_results) == len(events)
        assert sorted(result["vel_count"] for result in new_results) == list(range(1, 33))
        assert r.zcard(f"vel:{account}") == 32
        assert r.hget(f"acct:state:{account}", "tx_count") == "32"
    finally:
        keys = [
            f"vel:{account}",
            f"hll:devices:{account}",
            f"hll:accounts:{ip}",
            f"acct:state:{account}",
            *[f"dedup:{ev.tx_id}" for ev in events],
            *[f"tx:feat:{ev.tx_id}" for ev in events],
        ]
        r.delete(*keys)
        r.close()


def test_redis_hyperloglog_error_with_ten_thousand_unique_values() -> None:
    r = connect_redis(get_settings())
    key = f"TEST:hll:{uuid.uuid4().hex}"
    try:
        for start in range(0, 10_000, 1_000):
            r.pfadd(key, *[f"TEST:{start + i}" for i in range(1_000)])
        estimate = r.pfcount(key)
        assert abs(estimate - 10_000) / 10_000 <= 0.02
    finally:
        r.delete(key)
        r.close()


def test_redis_set_nx_ex_is_idempotent_and_blacklists_have_no_ttl() -> None:
    r = connect_redis(get_settings())
    key = f"TEST:dedup:{uuid.uuid4().hex}"
    member = f"TEST_{uuid.uuid4().hex}"
    blacklist_keys = ("blacklist:accounts", "blacklist:devices", "blacklist:ips")
    try:
        assert r.set(key, "1", nx=True, ex=60) is True
        assert r.set(key, "1", nx=True, ex=60) is None
        assert 0 < r.ttl(key) <= 60

        for blacklist_key in blacklist_keys:
            r.sadd(blacklist_key, member)
        assert {blacklist_key: r.ttl(blacklist_key) for blacklist_key in blacklist_keys} == {
            blacklist_key: -1 for blacklist_key in blacklist_keys
        }
    finally:
        r.delete(key)
        for blacklist_key in blacklist_keys:
            r.srem(blacklist_key, member)
        r.close()
