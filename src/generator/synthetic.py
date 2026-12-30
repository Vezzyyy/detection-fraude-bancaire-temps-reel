"""Générateur synthétique déterministe de transactions bancaires et fraudes.

Produit :
- `data/<scale>/entities.json`       : clients KYC, comptes, commerçants, appareils, IPs
- `data/<scale>/transactions.jsonl`  : événements bruts `transactions.raw` (SANS ground truth)
- `data/<scale>/ground_truth.jsonl`  : labels d'évaluation séparés (JAMAIS lus par le moteur)
"""

from __future__ import annotations

import argparse
import json
import random
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import UUID

import numpy as np

from src.config.settings import get_settings
from src.generator.catalog import (
    CITIES,
    DISTANT_CITY_PAIRS,
    FIRST_NAMES,
    ID_DOC_TYPES,
    LAST_NAMES,
    MERCHANT_CATEGORIES,
    SCALES,
)


def _det_uuid(rng: random.Random) -> str:
    return str(UUID(int=rng.getrandbits(128), version=4))


def _iso_from_ms(ts_ms: int) -> str:
    return datetime.fromtimestamp(ts_ms / 1000.0, tz=UTC).isoformat().replace("+00:00", "Z")


def _rand_ip(rng: random.Random, private_pool: bool = False) -> str:
    if private_pool:
        return f"185.220.{rng.randint(100, 120)}.{rng.randint(1, 254)}"
    return f"{rng.choice([41, 105, 196, 82, 90, 176, 51])}.{rng.randint(1, 250)}.{rng.randint(1, 250)}.{rng.randint(1, 254)}"


def generate_dataset(
    scale: str = "small",
    seed: int = 42,
    out_dir: Path | None = None,
    base_time_ms: int | None = None,
) -> dict[str, Any]:
    if scale not in SCALES:
        raise ValueError(f"Échelle invalide '{scale}' (attendu: {list(SCALES)})")

    cfg = SCALES[scale]
    rng = random.Random(seed)
    np_rng = np.random.default_rng(seed)

    settings = get_settings()
    target_dir = out_dir or (settings.data_dir / scale)
    target_dir.mkdir(parents=True, exist_ok=True)

    # Fenêtre temporelle de 24h centrée dans le passé récent (ou fixe déterministe)
    if base_time_ms is None:
        base_time_ms = int(datetime(2026, 12, 22, 8, 0, 0, tzinfo=UTC).timestamp() * 1000)
    span_ms = 20 * 3600 * 1000  # 20 heures

    # 1. Commerçants avec poids Zipf/Pareto (top 2 = hyper-commerçants → hot partitions Cassandra)
    merchants: list[dict[str, Any]] = []
    for i in range(cfg.num_merchants):
        cat = MERCHANT_CATEGORIES[i % len(MERCHANT_CATEGORIES)]
        if i == 0:
            name = "MegaMart Online Global"
            cat = "ECOMMERCE"
        elif i == 1:
            name = "PayFast SuperApp"
            cat = "TELECOM"
        else:
            name = f"Merchant_{cat}_{i:03d}"
        city = rng.choice(CITIES[:8])
        merchants.append(
            {
                "merchant_id": f"MRC-{i:04d}",
                "name": name,
                "merchant_category": cat,
                "country": city[1],
            }
        )
    ranks = np.arange(1, cfg.num_merchants + 1, dtype=np.float64)
    merchant_probs = 1.0 / (ranks**1.35)
    merchant_probs /= merchant_probs.sum()

    # 2. Clients KYC, comptes, appareils et IPs légitimes
    customers: list[dict[str, Any]] = []
    accounts: list[dict[str, Any]] = []
    devices: list[dict[str, Any]] = []
    ips: list[dict[str, Any]] = []

    ip_seen: set[str] = set()

    def alloc_ip(country: str, is_proxy: bool = False) -> dict[str, Any]:
        while True:
            addr = _rand_ip(rng, private_pool=is_proxy)
            if addr not in ip_seen:
                ip_seen.add(addr)
                obj = {"ip_address": addr, "country": country, "is_proxy": is_proxy}
                ips.append(obj)
                return obj

    for i in range(cfg.num_customers):
        cust_id = f"CUST-{i:05d}"
        home_city = rng.choice(CITIES[:11])
        first = rng.choice(FIRST_NAMES)
        last = rng.choice(LAST_NAMES)
        risk_tier = rng.choices(["LOW", "MEDIUM", "HIGH"], weights=[0.78, 0.17, 0.05])[0]
        kyc_status = rng.choices(["VERIFIED", "PENDING", "REJECTED"], weights=[0.92, 0.06, 0.02])[0]

        n_acc = 2 if rng.random() < 0.15 else 1
        cust_acc_ids: list[str] = []
        for _j in range(n_acc):
            acc_id = f"ACC-{len(accounts):06d}"
            cust_acc_ids.append(acc_id)
            dev_id = f"DEV-{len(devices):06d}"
            devices.append(
                {
                    "device_id": dev_id,
                    "fingerprint": f"fp_{rng.getrandbits(48):012x}",
                    "device_type": rng.choice(["MOBILE", "DESKTOP", "POS"]),
                }
            )
            ip_obj = alloc_ip(home_city[1], is_proxy=False)
            accounts.append(
                {
                    "account_id": acc_id,
                    "customer_id": cust_id,
                    "status": "ACTIVE",
                    "currency": "EUR",
                    "home_city": home_city,
                    "primary_device": dev_id,
                    "primary_ip": ip_obj["ip_address"],
                    "pre_blacklisted": False,
                }
            )

        customers.append(
            {
                "customer_id": cust_id,
                "full_name": f"{first} {last}",
                "email": f"{first.lower()}.{last.lower().replace(' ', '')}.{i}@bank-demo.ma",
                "risk_tier": risk_tier,
                "kyc": {
                    "status": kyc_status,
                    "country": home_city[1],
                    "id_document_type": rng.choice(ID_DOC_TYPES),
                    "verified_at": _iso_from_ms(base_time_ms - rng.randint(10, 400) * 86_400_000)
                    if kyc_status == "VERIFIED"
                    else None,
                    "addresses": [
                        {
                            "street": f"{rng.randint(1, 200)} Avenue Hassan II",
                            "city": home_city[0],
                            "postal_code": f"{rng.randint(10000, 99000)}",
                            "country": home_city[1],
                        }
                    ],
                },
                "thresholds": {
                    "daily_limit": float(rng.choice([1500, 3000, 5000, 10000])),
                    "alert_opt_in": True,
                },
                "accounts": cust_acc_ids,
                "created_at": _iso_from_ms(base_time_ms - rng.randint(30, 800) * 86_400_000),
            }
        )

    # Comptes historiques déjà blacklistés AVANT le flux (réaliste : fraudeurs connus)
    pre_bl_accounts = accounts[: cfg.num_pre_blacklisted]
    pre_bl_devices: list[str] = []
    pre_bl_ips: list[str] = []
    for acc in pre_bl_accounts:
        acc["status"] = "BLACKLISTED"
        acc["pre_blacklisted"] = True
        pre_bl_devices.append(acc["primary_device"])
        pre_bl_ips.append(acc["primary_ip"])

    clean_accounts = [a for a in accounts if not a["pre_blacklisted"]]

    # Allocation de sous-ensembles disjoints d'appareils/IPs propres aux scénarios
    transactions: list[dict[str, Any]] = []
    ground_truth: list[dict[str, Any]] = []

    def emit_tx(
        *,
        event_type: str,
        account: dict[str, Any],
        amount: float,
        channel: str,
        city: tuple[str, str, float, float],
        ts_ms: int,
        scenario: str,
        cluster_id: str | None = None,
        counterparty: str | None = None,
        merchant: dict[str, Any] | None = None,
        device_id: str | None = None,
        ip_address: str | None = None,
    ) -> str:
        tx_id = _det_uuid(rng)
        tx = {
            "tx_id": tx_id,
            "event_type": event_type,
            "account_id": account["account_id"],
            "counterparty_account_id": counterparty,
            "customer_id": account["customer_id"],
            "merchant_id": merchant["merchant_id"] if merchant else None,
            "merchant_category": merchant["merchant_category"] if merchant else None,
            "device_id": device_id or account["primary_device"],
            "ip_address": ip_address or account["primary_ip"],
            "amount": round(float(amount), 2),
            "currency": account["currency"],
            "channel": channel,
            "location": {
                "city": city[0],
                "country": city[1],
                "lat": round(city[2] + rng.uniform(-0.02, 0.02), 5),
                "lon": round(city[3] + rng.uniform(-0.02, 0.02), 5),
            },
            "timestamp": _iso_from_ms(ts_ms),
            "timestamp_ms": int(ts_ms),
        }
        transactions.append(tx)
        ground_truth.append(
            {
                "tx_id": tx_id,
                "is_fraud": scenario != "LEGIT",
                "scenario": scenario,
                "cluster_id": cluster_id,
                "account_id": account["account_id"],
                "timestamp_ms": int(ts_ms),
            }
        )
        return tx_id

    # Comptes réservés pour les scénarios afin d'éviter le bruit croisé
    reserved_ids: set[str] = set()

    # 3. Scénario 1 : Carding / vélocité élevée (8-12 petites tx en < 60s)
    for b in range(cfg.carding_bursts):
        acc = clean_accounts[b % len(clean_accounts)]
        reserved_ids.add(acc["account_id"])
        t0 = base_time_ms + rng.randint(1_200_000, span_ms - 600_000)
        burst_size = rng.randint(8, 12)
        cid = f"CARDING-{b:04d}"
        for k in range(burst_size):
            mrc = merchants[int(np_rng.choice(cfg.num_merchants, p=merchant_probs))]
            amt = rng.uniform(15.0, 95.0)
            emit_tx(
                event_type="PAYMENT",
                account=acc,
                amount=amt,
                channel="CARD",
                city=acc["home_city"],
                ts_ms=t0 + k * rng.randint(2_000, 4_500),
                scenario="CARDING_VELOCITY" if k >= 5 else "LEGIT",
                cluster_id=cid if k >= 5 else None,
                merchant=mrc,
            )

    # 4. Scénario 2 : Voyage impossible (2 villes distantes > 5000 km en 5-20 min)
    for p in range(cfg.travel_pairs):
        acc = rng.choice(clean_accounts)
        while acc["account_id"] in reserved_ids:
            acc = rng.choice(clean_accounts)
        reserved_ids.add(acc["account_id"])
        c1, c2 = rng.choice(DISTANT_CITY_PAIRS)
        t0 = base_time_ms + rng.randint(1_200_000, span_ms - 3_600_000)
        cid = f"TRAVEL-{p:04d}"
        emit_tx(
            event_type="PAYMENT",
            account=acc,
            amount=rng.uniform(40.0, 260.0),
            channel="CARD",
            city=c1,
            ts_ms=t0,
            scenario="LEGIT",
            cluster_id=cid,
            merchant=merchants[int(np_rng.choice(cfg.num_merchants, p=merchant_probs))],
        )
        emit_tx(
            event_type="PAYMENT",
            account=acc,
            amount=rng.uniform(250.0, 1400.0),
            channel="CARD",
            city=c2,
            ts_ms=t0 + rng.randint(5, 18) * 60_000,
            scenario="IMPOSSIBLE_TRAVEL",
            cluster_id=cid,
            merchant=merchants[int(np_rng.choice(cfg.num_merchants, p=merchant_probs))],
        )

    # 5. Scénario 3 : Anneaux de fraude circulaires (A -> B -> C -> D -> A, layering -2 à -5 %)
    for r in range(cfg.ring_clusters):
        ring_len = 4 if r % 2 == 0 else 3
        ring_accs: list[dict[str, Any]] = []
        for _ in range(ring_len):
            cand = rng.choice(clean_accounts)
            while cand["account_id"] in reserved_ids or cand in ring_accs:
                cand = rng.choice(clean_accounts)
            ring_accs.append(cand)
            reserved_ids.add(cand["account_id"])
        t0 = base_time_ms + rng.randint(1_800_000, span_ms - 3_600_000)
        amount = rng.uniform(1800.0, 8500.0)
        cid = f"RING-{r:04d}"
        for hop in range(ring_len):
            src = ring_accs[hop]
            dst = ring_accs[(hop + 1) % ring_len]
            emit_tx(
                event_type="TRANSFER",
                account=src,
                counterparty=dst["account_id"],
                amount=amount,
                channel="TRANSFER",
                city=src["home_city"],
                ts_ms=t0 + hop * rng.randint(120_000, 360_000),
                scenario="FRAUD_RING_CIRCULAR" if hop == ring_len - 1 else "LEGIT",
                cluster_id=cid,
            )
            amount *= rng.uniform(0.95, 0.98)

    # 6. Scénario 4 : Réseau de comptes mules (4-5 comptes partageant même device + IP proxy)
    for m in range(cfg.mule_clusters):
        mule_size = rng.randint(4, 5)
        mule_accs: list[dict[str, Any]] = []
        for _ in range(mule_size):
            cand = rng.choice(clean_accounts)
            while cand["account_id"] in reserved_ids or cand in mule_accs:
                cand = rng.choice(clean_accounts)
            mule_accs.append(cand)
            reserved_ids.add(cand["account_id"])

        shared_dev = f"DEV-MULE-{m:04d}"
        devices.append(
            {
                "device_id": shared_dev,
                "fingerprint": f"fp_mule_{m:04d}_{rng.getrandbits(24):06x}",
                "device_type": "MOBILE",
            }
        )
        shared_ip = alloc_ip(rng.choice(["NL", "NG", "AE", "DE"]), is_proxy=True)["ip_address"]
        t0 = base_time_ms + rng.randint(1_800_000, span_ms - 3_600_000)
        cid = f"MULE-{m:04d}"
        for idx, acc in enumerate(mule_accs):
            mrc = merchants[int(np_rng.choice(cfg.num_merchants, p=merchant_probs))]
            emit_tx(
                event_type="PAYMENT",
                account=acc,
                amount=rng.uniform(350.0, 1200.0),
                channel="MOBILE",
                city=acc["home_city"],
                ts_ms=t0 + idx * rng.randint(60_000, 240_000),
                scenario="MULE_NETWORK" if idx >= 2 else "LEGIT",
                cluster_id=cid,
                merchant=mrc,
                device_id=shared_dev,
                ip_address=shared_ip,
            )

    # 7. Scénario 5 : Contagion par proximité (1-3 sauts d'un compte pré-blacklisté)
    for c in range(cfg.contagion_clusters):
        bl_acc = pre_bl_accounts[c % len(pre_bl_accounts)]
        hop1 = rng.choice(clean_accounts)
        hop2 = rng.choice(clean_accounts)
        while hop1["account_id"] in reserved_ids:
            hop1 = rng.choice(clean_accounts)
        reserved_ids.add(hop1["account_id"])
        while hop2["account_id"] in reserved_ids:
            hop2 = rng.choice(clean_accounts)
        reserved_ids.add(hop2["account_id"])
        t0 = base_time_ms + rng.randint(600_000, span_ms - 3_600_000)
        cid = f"CONTAGION-{c:04d}"
        # Pont historique blacklisté -> hop1 -> hop2
        emit_tx(
            event_type="TRANSFER",
            account=bl_acc,
            counterparty=hop1["account_id"],
            amount=rng.uniform(600.0, 2000.0),
            channel="TRANSFER",
            city=bl_acc["home_city"],
            ts_ms=t0,
            scenario="PROXIMITY_CONTAGION",
            cluster_id=cid,
        )
        emit_tx(
            event_type="TRANSFER",
            account=hop1,
            counterparty=hop2["account_id"],
            amount=rng.uniform(500.0, 1800.0),
            channel="TRANSFER",
            city=hop1["home_city"],
            ts_ms=t0 + rng.randint(180_000, 480_000),
            scenario="PROXIMITY_CONTAGION",
            cluster_id=cid,
        )
        emit_tx(
            event_type="PAYMENT",
            account=hop2,
            amount=rng.uniform(300.0, 950.0),
            channel="CARD",
            city=hop2["home_city"],
            ts_ms=t0 + rng.randint(600_000, 1_200_000),
            scenario="PROXIMITY_CONTAGION",
            cluster_id=cid,
            merchant=merchants[int(np_rng.choice(cfg.num_merchants, p=merchant_probs))],
        )

    # 8. Trafic légitime restant (~95 %)
    non_reserved = [a for a in clean_accounts if a["account_id"] not in reserved_ids]
    if len(non_reserved) < 50:
        non_reserved = clean_accounts

    # Suivi du dernier timestamp par compte pour éviter les faux positifs de voyage impossible
    remaining = max(0, cfg.total_tx - len(transactions))
    for _ in range(remaining):
        acc = rng.choice(non_reserved)
        ts_ms = base_time_ms + rng.randint(0, span_ms)
        if rng.random() < 0.14:
            dst = rng.choice(non_reserved)
            while dst["account_id"] == acc["account_id"]:
                dst = rng.choice(non_reserved)
            amt = float(np.clip(np_rng.lognormal(mean=4.6, sigma=0.75), 10.0, 1200.0))
            emit_tx(
                event_type="TRANSFER",
                account=acc,
                counterparty=dst["account_id"],
                amount=amt,
                channel="TRANSFER",
                city=acc["home_city"],
                ts_ms=ts_ms,
                scenario="LEGIT",
            )
        else:
            mrc = merchants[int(np_rng.choice(cfg.num_merchants, p=merchant_probs))]
            amt = float(np.clip(np_rng.lognormal(mean=3.8, sigma=0.8), 5.0, 900.0))
            ch = rng.choices(["CARD", "MOBILE", "ATM"], weights=[0.65, 0.27, 0.08])[0]
            emit_tx(
                event_type="PAYMENT" if ch != "ATM" else "WITHDRAWAL",
                account=acc,
                amount=amt,
                channel=ch,
                city=acc["home_city"],
                ts_ms=ts_ms,
                scenario="LEGIT",
                merchant=mrc,
            )

    # Tri chronologique global (préserve l'ordre event-time lors de la lecture séquentielle)
    order = sorted(range(len(transactions)), key=lambda i: (transactions[i]["timestamp_ms"], i))
    transactions = [transactions[i] for i in order]
    ground_truth = [ground_truth[i] for i in order]

    # Sauvegarde des 3 artefacts séparés
    entities = {
        "scale": scale,
        "seed": seed,
        "customers": customers,
        "accounts": accounts,
        "merchants": merchants,
        "devices": devices,
        "ips": ips,
        "pre_blacklisted": {
            "accounts": [a["account_id"] for a in pre_bl_accounts],
            "devices": pre_bl_devices,
            "ips": pre_bl_ips,
        },
    }
    (target_dir / "entities.json").write_text(
        json.dumps(entities, ensure_ascii=False), encoding="utf-8"
    )
    with (target_dir / "transactions.jsonl").open("w", encoding="utf-8") as f:
        for tx in transactions:
            f.write(json.dumps(tx, ensure_ascii=False) + "\n")
    with (target_dir / "ground_truth.jsonl").open("w", encoding="utf-8") as f:
        for gt in ground_truth:
            f.write(json.dumps(gt, ensure_ascii=False) + "\n")

    # Statistiques de contrôle
    scenario_counts: dict[str, int] = {}
    for gt in ground_truth:
        scenario_counts[gt["scenario"]] = scenario_counts.get(gt["scenario"], 0) + 1
    fraud_total = sum(v for k, v in scenario_counts.items() if k != "LEGIT")
    return {
        "dir": str(target_dir),
        "total_tx": len(transactions),
        "fraud_tx": fraud_total,
        "fraud_pct": round(100.0 * fraud_total / max(1, len(transactions)), 2),
        "scenarios": scenario_counts,
        "customers": len(customers),
        "accounts": len(accounts),
        "merchants": len(merchants),
        "top_merchant": merchants[0]["merchant_id"],
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Générateur synthétique de fraude bancaire")
    parser.add_argument("--scale", choices=list(SCALES), default="small")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--out", type=Path, default=None)
    args = parser.parse_args()
    summary = generate_dataset(scale=args.scale, seed=args.seed, out_dir=args.out)
    print(json.dumps(summary, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
