"""Tests d'intégration : validation $jsonSchema MongoDB et détection des 5 scénarios."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime

import pytest
from pymongo.errors import WriteError

from src.common.mongo_client import MongoReplicaRouter
from src.common.neo4j_client import connect_neo4j
from src.config.settings import get_settings
from src.scoring.neo4j_queries import (
    detect_blacklisted_proximity,
    detect_circular_ring,
    detect_mule_sharing,
)
from src.scoring.rules import evaluate_rules


def test_mongo_json_schema_rejects_invalid_alert() -> None:
    settings = get_settings()
    router = MongoReplicaRouter(settings)
    bad_alert = {
        "alert_id": f"BAD-{uuid.uuid4().hex[:8]}",
        "tx_id": str(uuid.uuid4()),
        "customer_id": "CUST-TEST",
        "account_id": "ACC-TEST",
        "risk_score": 150,  # INVALIDE (> 100)
        "severity": "INVALID_SEV",  # INVALIDE (hors enum)
        "status": "OPEN",
        "triggered_rules": [],  # INVALIDE (minItems: 1)
        "transaction_snapshot": {},
        "evidence": {},
        "status_history": [],
        "created_at": datetime.now(UTC),
        "updated_at": datetime.now(UTC),
    }
    try:
        with pytest.raises(WriteError) as error:
            router.execute_with_failover(lambda db: db["fraud_alerts"].insert_one(bad_alert))
        assert error.value.code == 121
    finally:
        router.close()


def test_mongo_explain_uses_esr_and_open_partial_indexes() -> None:
    settings = get_settings()
    router = MongoReplicaRouter(settings)
    indexes = (
        "ix_alerts_esr_status_score_date",
        "ix_alerts_partial_open",
    )

    def inspect_plan(value: object) -> tuple[set[str], set[str]]:
        stages: set[str] = set()
        used_indexes: set[str] = set()
        if isinstance(value, dict):
            if isinstance(value.get("stage"), str):
                stages.add(value["stage"])
            if isinstance(value.get("indexName"), str):
                used_indexes.add(value["indexName"])
            for nested in value.values():
                child_stages, child_indexes = inspect_plan(nested)
                stages.update(child_stages)
                used_indexes.update(child_indexes)
        elif isinstance(value, list):
            for nested in value:
                child_stages, child_indexes = inspect_plan(nested)
                stages.update(child_stages)
                used_indexes.update(child_indexes)
        return stages, used_indexes

    try:
        def _explain(db: object) -> dict[str, tuple[set[str], set[str]]]:
            result = {}
            for index_name in indexes:
                plan = db.command(
                    {
                        "explain": {
                            "find": "fraud_alerts",
                            "filter": {"status": "OPEN", "risk_score": {"$gte": 75}},
                            "sort": {"risk_score": -1, "created_at": -1},
                            "limit": 25,
                            "hint": index_name,
                        },
                        "verbosity": "queryPlanner",
                    }
                )
                result[index_name] = inspect_plan(plan["queryPlanner"]["winningPlan"])
            return result

        plans = router.execute_with_failover(_explain)
        for index_name, (stages, used_indexes) in plans.items():
            assert "IXSCAN" in stages
            assert index_name in used_indexes
    finally:
        router.close()


def test_mongo_json_schema_accepts_valid_alert_and_cleans_up() -> None:
    settings = get_settings()
    router = MongoReplicaRouter(settings)
    alert_id = f"TEST-{uuid.uuid4().hex[:10].upper()}"
    tx_id = str(uuid.uuid4())
    now = datetime.now(UTC)
    good_alert = {
        "alert_id": alert_id,
        "tx_id": tx_id,
        "customer_id": "CUST-TEST",
        "account_id": "ACC-TEST",
        "risk_score": 75.0,
        "severity": "HIGH",
        "status": "OPEN",
        "triggered_rules": [
            {"rule_code": "CIRCULAR_FRAUD_RING", "weight": 75.0, "description": "Cycle test 3 sauts"}
        ],
        "transaction_snapshot": {
            "tx_id": tx_id,
            "amount": 2500.0,
            "currency": "EUR",
            "channel": "TRANSFER",
            "country": "MA",
            "tx_ts": now,
        },
        "evidence": {"redis": {}, "neo4j": {}, "pipeline_lag_ms": 12.5},
        "status_history": [
            {"status": "OPEN", "changed_by": "pytest", "changed_at": now, "note": "ok"}
        ],
        "created_at": now,
        "updated_at": now,
    }
    try:
        router.execute_with_failover(lambda db: db["fraud_alerts"].insert_one(good_alert))
        found = router.execute_with_failover(
            lambda db: db["fraud_alerts"].find_one({"alert_id": alert_id})
        )
        assert found is not None
        assert found["risk_score"] == 75.0
    finally:
        router.execute_with_failover(
            lambda db: db["fraud_alerts"].delete_one({"alert_id": alert_id})
        )
        router.close()


def test_scoring_all_five_scenarios_rules() -> None:
    settings = get_settings()

    # 1. Carding velocity
    s1, r1 = evaluate_rules(settings, {"vel_count": 9, "vel_sum": 600.0}, None, {}, None)
    assert s1 >= 50 and "CARDING_VELOCITY_COUNT" in {r.rule_code for r in r1}

    # 2. Impossible travel
    s2, r2 = evaluate_rules(
        settings,
        {"prev_ts": 1000, "dist_km": 6000.0, "speed_kmh": 18000.0, "prev_country": "MA"},
        None,
        {},
        None,
    )
    assert s2 >= 50 and "IMPOSSIBLE_TRAVEL" in {r.rule_code for r in r2}

    # 3. Circular fraud ring
    s3, r3 = evaluate_rules(
        settings,
        {},
        {"ring_accounts": ["A", "B", "C", "A"], "hops": 3, "ring_amounts": [1000, 970, 940]},
        {},
        None,
    )
    assert s3 >= 50 and "CIRCULAR_FRAUD_RING" in {r.rule_code for r in r3}

    # 4. Mule network
    s4, r4 = evaluate_rules(
        settings,
        {},
        None,
        {"dev_account_count": 4, "ip_account_count": 4, "is_proxy_ip": True},
        None,
    )
    assert s4 >= 50 and "MULE_SHARED_DEVICE" in {r.rule_code for r in r4}

    # 5. Proximity contagion
    s5, r5 = evaluate_rules(
        settings,
        {},
        None,
        {},
        {"blacklisted_account": "BL-1", "hops": 2, "path_nodes": ["X", "Y", "BL-1"]},
    )
    assert s5 >= 50 and "PROXIMITY_BLACKLISTED" in {r.rule_code for r in r5}


def test_neo4j_ring_mule_and_proximity_queries() -> None:
    settings = get_settings()
    driver = connect_neo4j(settings)
    tag = uuid.uuid4().hex[:8]
    a, b, c = f"T-A-{tag}", f"T-B-{tag}", f"T-C-{tag}"
    bl = f"T-BL-{tag}"
    dev = f"T-DEV-{tag}"
    legit = f"TEST-LEGIT-{tag}"
    legit_dev = f"TEST-LEGIT-DEV-{tag}"
    legit_ip = f"192.0.2.{uuid.uuid4().int % 254 + 1}"
    ip = f"185.220.99.{uuid.uuid4().int % 200 + 1}"
    now_ms = 1_766_400_000_000
    try:
        with driver.session() as session:
            session.run(
                """
                MERGE (a:Account {account_id: $a}) SET a.status = 'ACTIVE'
                MERGE (b:Account {account_id: $b}) SET b.status = 'ACTIVE'
                MERGE (c:Account {account_id: $c}) SET c.status = 'ACTIVE'
                MERGE (bl:Account {account_id: $bl}) SET bl.status = 'BLACKLISTED'
                MERGE (d:Device {device_id: $dev})
                MERGE (i:IP {address: $ip}) SET i.is_proxy = true, i.country = 'NL'
                MERGE (legit:Account {account_id: $legit}) SET legit.status = 'ACTIVE'
                MERGE (legit_d:Device {device_id: $legit_dev})
                MERGE (legit_i:IP {address: $legit_ip}) SET legit_i.is_proxy = false
                MERGE (legit)-[:USED_DEVICE {last_seen: $ts3, count: 1}]->(legit_d)
                MERGE (legit)-[:CONNECTED_FROM {last_seen: $ts3, count: 1}]->(legit_i)
                CREATE (a)-[:TRANSFERRED {tx_id: $t1, amount: 2000.0, ts: $ts1}]->(b)
                CREATE (b)-[:TRANSFERRED {tx_id: $t2, amount: 1940.0, ts: $ts2}]->(c)
                CREATE (c)-[:TRANSFERRED {tx_id: $t3, amount: 1880.0, ts: $ts3}]->(a)
                CREATE (bl)-[:TRANSFERRED {tx_id: $t4, amount: 500.0, ts: $ts1}]->(a)
                CREATE (a)-[:USED_DEVICE {last_seen: $ts3, count: 1}]->(d)
                CREATE (b)-[:USED_DEVICE {last_seen: $ts3, count: 1}]->(d)
                CREATE (c)-[:USED_DEVICE {last_seen: $ts3, count: 1}]->(d)
                CREATE (a)-[:CONNECTED_FROM {last_seen: $ts3, count: 1}]->(i)
                CREATE (b)-[:CONNECTED_FROM {last_seen: $ts3, count: 1}]->(i)
                CREATE (c)-[:CONNECTED_FROM {last_seen: $ts3, count: 1}]->(i)
                """,
                a=a, b=b, c=c, bl=bl, dev=dev, ip=ip, legit=legit,
                legit_dev=legit_dev, legit_ip=legit_ip,
                t1=str(uuid.uuid4()), t2=str(uuid.uuid4()),
                t3=str(uuid.uuid4()), t4=str(uuid.uuid4()),
                ts1=now_ms, ts2=now_ms + 60_000, ts3=now_ms + 120_000,
            ).consume()

            ring = detect_circular_ring(session, a, now_ms + 120_000, 3_600_000)
            assert ring is not None
            assert ring["hops"] == 3

            mule = detect_mule_sharing(session, dev, ip, now_ms + 120_000)
            assert mule["dev_account_count"] == 3
            assert mule["ip_account_count"] == 3
            assert mule["is_proxy_ip"] is True

            prox = detect_blacklisted_proximity(session, b)
            assert prox is not None
            assert prox["blacklisted_account"] == bl
            assert prox["hops"] == 2

            assert detect_circular_ring(session, legit, now_ms + 120_000, 3_600_000) is None
            legit_mule = detect_mule_sharing(session, legit_dev, legit_ip, now_ms + 120_000)
            assert legit_mule["dev_account_count"] == 1
            assert legit_mule["ip_account_count"] == 1
            assert legit_mule["is_proxy_ip"] is False
            assert detect_blacklisted_proximity(session, legit) is None
    finally:
        with driver.session() as session:
            session.run(
                """
                MATCH (n)
                WHERE n.account_id IN $accs OR n.device_id IN $devs OR n.address IN $ips
                DETACH DELETE n
                """,
                accs=[a, b, c, bl, legit],
                devs=[dev, legit_dev],
                ips=[ip, legit_ip],
            ).consume()
        driver.close()
