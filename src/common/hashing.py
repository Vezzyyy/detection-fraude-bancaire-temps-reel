"""Fonctions déterministes de salting (anti-hot-partition Cassandra) et de bucketing."""

from __future__ import annotations

import hashlib


def compute_salt_bucket(tx_id: str, num_buckets: int = 8) -> int:
    """Hash déterministe BLAKE2b de `tx_id` dans `[0, num_buckets - 1]`.

    Utilisé pour répartir uniformément les écritures d'un hyper-commerçant
    entre plusieurs partitions Cassandra (`transactions_by_merchant_bucket`).
    """
    digest = hashlib.blake2b(tx_id.encode("utf-8"), digest_size=4).digest()
    return int.from_bytes(digest, "big") % num_buckets
