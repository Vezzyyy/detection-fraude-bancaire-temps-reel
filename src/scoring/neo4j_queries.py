"""Requêtes Cypher analytiques de fraude (exploitant l'index-free adjacency Neo4j)."""

from __future__ import annotations

from typing import Any

# 1. Anneau de transferts circulaires (3 à 5 sauts) dans une fenêtre glissante
#    avec conservation approximative des montants (layering, indépendant de l'arête de fermeture).
CYPHER_CIRCULAR_RING = """
MATCH p = (a:Account {account_id: $account_id})-[:TRANSFERRED*3..5]->(a)
WITH p, nodes(p) AS ns, relationships(p) AS rs
WHERE ALL(r IN rs WHERE r.ts >= $min_ts AND r.ts <= $max_ts)
  AND NONE(i IN range(0, size(ns) - 2) WHERE
      ANY(j IN range(i + 1, size(ns) - 2) WHERE ns[i] = ns[j]))
WITH p, ns, rs,
     reduce(mn = rs[0].amount, r IN rs | CASE WHEN r.amount < mn THEN r.amount ELSE mn END) AS min_amt,
     reduce(mx = rs[0].amount, r IN rs | CASE WHEN r.amount > mx THEN r.amount ELSE mx END) AS max_amt
WHERE max_amt > 0 AND min_amt >= max_amt * 0.70
RETURN [n IN ns | n.account_id] AS ring_accounts,
       [r IN rs | r.amount] AS ring_amounts,
       [r IN rs | r.tx_id] AS ring_tx_ids,
       length(p) AS hops
LIMIT 3
"""

# 2. Partage d'appareils / d'IPs (comptes mules)
CYPHER_MULE_SHARING = """
MATCH (d:Device {device_id: $device_id})
OPTIONAL MATCH (acc_d:Account)-[ud:USED_DEVICE]->(d)
WHERE ud.last_seen >= $min_ts
WITH d, collect(DISTINCT acc_d.account_id) AS dev_accounts
MATCH (i:IP {address: $ip_address})
OPTIONAL MATCH (acc_i:Account)-[cf:CONNECTED_FROM]->(i)
WHERE cf.last_seen >= $min_ts
RETURN dev_accounts,
       size(dev_accounts) AS dev_account_count,
       collect(DISTINCT acc_i.account_id) AS ip_accounts,
       size(collect(DISTINCT acc_i.account_id)) AS ip_account_count,
       coalesce(i.is_proxy, false) AS is_proxy_ip
"""

# 2bis. Exploration multi-sauts (2 à 4 sauts) autour d'un compte suspect via device/IP
CYPHER_MULE_MULTIHOP = """
MATCH (start:Account {account_id: $account_id})
MATCH p = (start)-[:USED_DEVICE|CONNECTED_FROM*2..4]-(peer:Account)
WHERE peer <> start
RETURN DISTINCT peer.account_id AS peer_account,
       length(p) AS hops,
       [n IN nodes(p) | coalesce(n.account_id, n.device_id, n.address)] AS path_nodes
LIMIT 25
"""

# 3. Proximité par plus court chemin à un compte pré-blacklisté
CYPHER_BLACKLIST_PROXIMITY = """
MATCH (a:Account {account_id: $account_id})
MATCH (b:Account {status: 'BLACKLISTED'})
WHERE a <> b
MATCH p = shortestPath((a)-[:TRANSFERRED|USED_DEVICE|CONNECTED_FROM*1..4]-(b))
RETURN b.account_id AS blacklisted_account,
       length(p) AS hops,
       [n IN nodes(p) | coalesce(n.account_id, n.device_id, n.address)] AS path_nodes
ORDER BY hops ASC
LIMIT 1
"""


def detect_circular_ring(
    session: Any,
    account_id: str,
    tx_ts_ms: int,
    window_ms: int,
) -> dict[str, Any] | None:
    rec = session.run(
        CYPHER_CIRCULAR_RING,
        account_id=account_id,
        min_ts=tx_ts_ms - window_ms,
        max_ts=tx_ts_ms + 60_000,
    ).single()
    if rec is None:
        return None
    return {
        "ring_accounts": list(rec["ring_accounts"]),
        "ring_amounts": [round(float(x), 2) for x in rec["ring_amounts"]],
        "ring_tx_ids": list(rec["ring_tx_ids"]),
        "hops": int(rec["hops"]),
    }


def detect_mule_sharing(
    session: Any,
    device_id: str,
    ip_address: str,
    tx_ts_ms: int,
    window_ms: int = 86_400_000,
) -> dict[str, Any]:
    rec = session.run(
        CYPHER_MULE_SHARING,
        device_id=device_id,
        ip_address=ip_address,
        min_ts=tx_ts_ms - window_ms,
    ).single()
    if rec is None:
        return {
            "dev_account_count": 0,
            "dev_accounts": [],
            "ip_account_count": 0,
            "ip_accounts": [],
            "is_proxy_ip": False,
        }
    return {
        "dev_account_count": int(rec["dev_account_count"]),
        "dev_accounts": list(rec["dev_accounts"])[:10],
        "ip_account_count": int(rec["ip_account_count"]),
        "ip_accounts": list(rec["ip_accounts"])[:10],
        "is_proxy_ip": bool(rec["is_proxy_ip"]),
    }


def detect_blacklisted_proximity(
    session: Any,
    account_id: str,
) -> dict[str, Any] | None:
    rec = session.run(CYPHER_BLACKLIST_PROXIMITY, account_id=account_id).single()
    if rec is None:
        return None
    return {
        "blacklisted_account": rec["blacklisted_account"],
        "hops": int(rec["hops"]),
        "path_nodes": list(rec["path_nodes"]),
    }


def extract_profile_db_hits(query_plan: dict[str, Any] | Any) -> dict[str, Any]:
    """Parcourt récursivement un plan Neo4j PROFILE/EXPLAIN pour sommer les `dbHits`."""
    total_db_hits = 0
    total_rows = 0
    operators: list[str] = []

    def _walk(node: Any) -> None:
        nonlocal total_db_hits, total_rows
        if node is None:
            return
        if isinstance(node, dict):
            total_db_hits += int(node.get("dbHits", 0) or 0)
            total_rows += int(node.get("rows", 0) or 0)
            op = node.get("operatorType")
            if op:
                operators.append(str(op))
            for child in node.get("children", []) or []:
                _walk(child)
        else:
            # Support objet Plan / dict-like neo4j driver
            total_db_hits += int(getattr(node, "db_hits", 0) or 0)
            total_rows += int(getattr(node, "rows", 0) or 0)
            op = getattr(node, "operator_type", None)
            if op:
                operators.append(str(op))
            for child in getattr(node, "children", []) or []:
                _walk(child)

    _walk(query_plan)
    return {
        "total_db_hits": total_db_hits,
        "total_rows": total_rows,
        "operators": operators,
    }
