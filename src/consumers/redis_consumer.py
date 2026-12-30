"""Consumer Redis — Exécution atomique du script Lua (ZSET, HLL, HASH, SET, dedup)."""

from __future__ import annotations

import argparse
import json
import time
from typing import Any

from src.common.redis_client import connect_redis, load_lua_script, parse_kv_array
from src.common.schemas import TransactionEvent
from src.config.settings import Settings, get_settings
from src.consumers.base import BaseTransactionConsumer


def ingest_tx_redis(
    script: Any,
    settings: Settings,
    ev: TransactionEvent,
    feat_ttl_s: int = 300,
) -> dict[str, Any]:
    """Exécute `process_tx.lua` pour une transaction et retourne les features calculées."""
    keys = [
        f"dedup:{ev.tx_id}",
        f"vel:{ev.account_id}",
        f"hll:devices:{ev.account_id}",
        f"hll:accounts:{ev.ip_address}",
        f"acct:state:{ev.account_id}",
        "blacklist:accounts",
        "blacklist:devices",
        "blacklist:ips",
        f"tx:feat:{ev.tx_id}",
    ]
    args = [
        ev.tx_id,
        f"{ev.amount:.2f}",
        str(ev.timestamp_ms),
        ev.device_id,
        ev.account_id,
        ev.ip_address,
        str(ev.location.lat),
        str(ev.location.lon),
        ev.location.country,
        str(settings.redis_dedup_ttl_seconds),
        str(settings.redis_vel_ttl_seconds),
        str(settings.redis_hll_ttl_seconds),
        str(settings.redis_state_ttl_seconds),
        str(settings.velocity_window_ms),
        str(settings.velocity_sum_window_ms),
        str(feat_ttl_s),
    ]
    kv = parse_kv_array(script(keys=keys, args=args))
    return {
        "duplicate": kv["DUP"] == "1",
        "vel_count": int(kv["vel_count"]),
        "vel_sum": float(kv["vel_sum"]),
        "hll_devices": int(kv["hll_devices"]),
        "hll_accounts_ip": int(kv["hll_accounts_ip"]),
        "dist_km": float(kv["dist_km"]),
        "speed_kmh": float(kv["speed_kmh"]),
        "prev_country": kv["prev_country"],
        "prev_ts": int(kv["prev_ts"]),
        "mean_amount": float(kv["mean_amount"]),
        "tx_count": int(kv["tx_count"]),
        "bl_account": kv["bl_account"] == "1",
        "bl_device": kv["bl_device"] == "1",
        "bl_ip": kv["bl_ip"] == "1",
    }


class RedisTransactionConsumer(BaseTransactionConsumer):
    def __init__(
        self,
        settings: Settings,
        group_id: str = "redis-velocity-writer",
        batch_size: int = 1,
    ) -> None:
        super().__init__(settings=settings, group_id=group_id, batch_size=batch_size, flush_interval_s=0.05)
        self.redis = connect_redis(settings)
        self.process_script = load_lua_script(self.redis, "process_tx.lua")

    def process_batch(self, events: list[TransactionEvent]) -> list[tuple[float, float | None, bool]]:
        results: list[tuple[float, float | None, bool]] = []
        now_ms = int(time.time() * 1000)
        for ev in events:
            t0 = time.perf_counter()
            feats = ingest_tx_redis(self.process_script, self.settings, ev)
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            lag_ms = float(now_ms - ev.produced_at_ms) if ev.produced_at_ms else None
            results.append((elapsed_ms, lag_ms, feats["duplicate"]))
        return results

    def close(self) -> None:
        self.redis.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Consumer Redis (Lua atomique)")
    parser.add_argument("--idle-stop", type=float, default=None)
    args = parser.parse_args()
    settings = get_settings()
    consumer = RedisTransactionConsumer(settings)
    print(json.dumps(consumer.run(stop_after_idle_s=args.idle_stop), indent=2))


if __name__ == "__main__":
    main()
