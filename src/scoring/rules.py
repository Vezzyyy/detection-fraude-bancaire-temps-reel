"""Règles explicables de scoring multi-moteurs (Redis + Neo4j)."""

from __future__ import annotations

from typing import Any

from src.common.schemas import TriggeredRule
from src.config.settings import Settings


def evaluate_rules(
    settings: Settings,
    redis_feats: dict[str, Any],
    neo4j_ring: dict[str, Any] | None,
    neo4j_mule: dict[str, Any],
    neo4j_prox: dict[str, Any] | None,
) -> tuple[float, list[TriggeredRule]]:
    """Calcule `(risk_score [0..100], triggered_rules)` à partir des signaux multi-moteurs."""
    rules: list[TriggeredRule] = []

    # --- Signaux Redis (latence sub-ms) ---
    if redis_feats.get("bl_account") or redis_feats.get("bl_device") or redis_feats.get("bl_ip"):
        hits = []
        if redis_feats.get("bl_account"):
            hits.append("account")
        if redis_feats.get("bl_device"):
            hits.append("device")
        if redis_feats.get("bl_ip"):
            hits.append("ip")
        rules.append(
            TriggeredRule(
                rule_code="BLACKLIST_HIT",
                weight=100.0,
                description=f"Correspondance directe dans la blacklist permanente Redis ({', '.join(hits)})",
            )
        )

    vel_count = int(redis_feats.get("vel_count", 0))
    if vel_count > settings.velocity_max_count:
        rules.append(
            TriggeredRule(
                rule_code="CARDING_VELOCITY_COUNT",
                weight=55.0,
                description=(
                    f"Vélocité élevée : {vel_count} transactions en "
                    f"{settings.velocity_window_ms // 1000}s (seuil > {settings.velocity_max_count})"
                ),
            )
        )

    vel_sum = float(redis_feats.get("vel_sum", 0.0))
    if vel_sum > settings.velocity_max_sum:
        rules.append(
            TriggeredRule(
                rule_code="CARDING_VELOCITY_SUM",
                weight=40.0,
                description=(
                    f"Cumul glissant élevé : {vel_sum:.2f} EUR sur "
                    f"{settings.velocity_sum_window_ms // 1000}s (seuil > {settings.velocity_max_sum:.0f})"
                ),
            )
        )

    dist_km = float(redis_feats.get("dist_km", 0.0))
    speed_kmh = float(redis_feats.get("speed_kmh", 0.0))
    prev_ts = int(redis_feats.get("prev_ts", 0))
    if prev_ts > 0 and dist_km >= 300.0 and speed_kmh > settings.impossible_travel_kmh:
        rules.append(
            TriggeredRule(
                rule_code="IMPOSSIBLE_TRAVEL",
                weight=65.0,
                description=(
                    f"Voyage impossible : {dist_km:.0f} km depuis "
                    f"{redis_feats.get('prev_country', '?')} à {speed_kmh:.0f} km/h "
                    f"(seuil > {settings.impossible_travel_kmh:.0f} km/h)"
                ),
            )
        )

    hll_devices = int(redis_feats.get("hll_devices", 0))
    if hll_devices >= 4:
        rules.append(
            TriggeredRule(
                rule_code="HLL_DEVICE_SPIKE",
                weight=20.0,
                description=f"Cardinality HyperLogLog élevée : ~{hll_devices} appareils distincts pour ce compte",
            )
        )

    # --- Signaux Neo4j (graphe multi-sauts) ---
    if neo4j_ring is not None:
        rules.append(
            TriggeredRule(
                rule_code="CIRCULAR_FRAUD_RING",
                weight=75.0,
                description=(
                    f"Anneau de transferts circulaires ({neo4j_ring['hops']} sauts) : "
                    f"{' -> '.join(neo4j_ring['ring_accounts'])}"
                ),
            )
        )

    dev_cnt = int(neo4j_mule.get("dev_account_count", 0))
    ip_cnt = int(neo4j_mule.get("ip_account_count", 0))
    is_proxy = bool(neo4j_mule.get("is_proxy_ip", False))
    if dev_cnt >= 3:
        rules.append(
            TriggeredRule(
                rule_code="MULE_SHARED_DEVICE",
                weight=55.0,
                description=f"Appareil partagé entre {dev_cnt} comptes distincts (réseau de mules probable)",
            )
        )
    if ip_cnt >= 3 and is_proxy:
        rules.append(
            TriggeredRule(
                rule_code="MULE_SHARED_PROXY_IP",
                weight=40.0,
                description=f"IP proxy partagée entre {ip_cnt} comptes distincts",
            )
        )
    elif ip_cnt >= 5:
        rules.append(
            TriggeredRule(
                rule_code="MULE_SHARED_IP",
                weight=25.0,
                description=f"Adresse IP partagée entre {ip_cnt} comptes distincts",
            )
        )

    if neo4j_prox is not None:
        hops = int(neo4j_prox["hops"])
        if hops == 1:
            weight = 60.0
        elif hops <= 3:
            weight = 50.0
        else:
            weight = 30.0
        rules.append(
            TriggeredRule(
                rule_code="PROXIMITY_BLACKLISTED",
                weight=weight,
                description=(
                    f"Compte à {hops} saut(s) du compte blacklisté "
                    f"{neo4j_prox['blacklisted_account']}"
                ),
            )
        )

    raw_score = sum(r.weight for r in rules)
    return min(100.0, round(raw_score, 2)), rules
