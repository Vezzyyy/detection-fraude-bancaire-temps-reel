"""Démo 03 — Redis Internals : Lua atomique, HyperLogLog vs SET, dédup et volatile-lru."""

from __future__ import annotations

import sys
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from rich.console import Console
from rich.panel import Panel
from rich.table import Table

from src.common.redis_client import connect_redis, load_lua_script
from src.common.schemas import Location, TransactionEvent
from src.config.settings import get_settings
from src.consumers.redis_consumer import ingest_tx_redis

console = Console()


def main() -> None:
    settings = get_settings()
    r = connect_redis(settings)
    script = load_lua_script(r, "process_tx.lua")
    tag = uuid.uuid4().hex[:8]

    console.print(Panel.fit(
        "[bold cyan]DÉMO 03 — Redis Internals : Lua, HyperLogLog, Dédup & volatile-lru[/bold cyan]",
        border_style="cyan",
    ))

    keys_to_clean: list[str] = []
    try:
        # 1. Config mémoire & persistance
        cfg = r.config_get("*")
        cfg_tbl = Table(title="1. Configuration mémoire & persistance hybride")
        cfg_tbl.add_column("Paramètre")
        cfg_tbl.add_column("Valeur")
        for k in ("maxmemory", "maxmemory-policy", "appendonly", "appendfsync", "aof-use-rdb-preamble", "save"):
            cfg_tbl.add_row(k, str(cfg.get(k, "?")))
        console.print(cfg_tbl)

        # 2. HyperLogLog vs SET (mémoire O(1) vs O(N))
        hll_key = f"demo:hll:{tag}"
        set_key = f"demo:set:{tag}"
        keys_to_clean += [hll_key, set_key]
        n_items = 20_000
        pipe = r.pipeline()
        for i in range(n_items):
            val = f"device-fingerprint-{i:06d}"
            pipe.pfadd(hll_key, val)
            pipe.sadd(set_key, val)
            if i % 2000 == 1999:
                pipe.execute()
                pipe = r.pipeline()
        pipe.execute()

        hll_count = r.pfcount(hll_key)
        set_count = r.scard(set_key)
        hll_mem = int(r.memory_usage(hll_key) or 0)
        set_mem = int(r.memory_usage(set_key) or 0)
        err_pct = 100.0 * abs(hll_count - set_count) / set_count

        mem_tbl = Table(title=f"2. HyperLogLog vs SET ({n_items} appareils distincts)")
        mem_tbl.add_column("Structure")
        mem_tbl.add_column("Cardinalité", justify="right")
        mem_tbl.add_column("Mémoire (Ko)", justify="right")
        mem_tbl.add_column("Erreur", justify="right")
        mem_tbl.add_row("SET exact O(N)", str(set_count), f"[red]{set_mem/1024:.1f} Ko[/red]", "0.00%")
        mem_tbl.add_row("HyperLogLog O(1)", str(hll_count), f"[green]{hll_mem/1024:.1f} Ko[/green]", f"{err_pct:.2f}%")
        console.print(mem_tbl)

        # 3. Lua atomique + déduplication
        acc = f"DEMO-ACC-{tag}"
        tx_id = str(uuid.uuid4())
        ev = TransactionEvent(
            tx_id=tx_id,
            event_type="PAYMENT",
            account_id=acc,
            customer_id="DEMO-CUST",
            device_id=f"DEMO-DEV-{tag}",
            ip_address="196.10.20.30",
            amount=120.0,
            currency="EUR",
            channel="CARD",
            location=Location(city="Casablanca", country="MA", lat=33.5731, lon=-7.5898),
            timestamp="2026-12-22T12:00:00Z",
            timestamp_ms=1_766_404_800_000,
        )
        keys_to_clean += [f"vel:{acc}", f"hll:devices:{acc}", "hll:accounts:196.10.20.30", f"acct:state:{acc}", f"dedup:{tx_id}", f"tx:feat:{tx_id}"]
        f1 = ingest_tx_redis(script, settings, ev)
        f2 = ingest_tx_redis(script, settings, ev)
        console.print(
            f"\n[bold]3. Idempotence Lua :[/bold] "
            f"1er envoi dup=[green]{f1['duplicate']}[/green] vel_count={f1['vel_count']} | "
            f"2e envoi (rejeu) dup=[yellow]{f2['duplicate']}[/yellow] | "
            f"ZCARD réel={r.zcard(f'vel:{acc}')}"
        )

        # 4. Preuve TTL : blacklists sans TTL vs clés volatiles avec TTL
        bl_ttl = r.ttl("blacklist:accounts")
        vel_ttl = r.ttl(f"vel:{acc}")
        dedup_ttl = r.ttl(f"dedup:{tx_id}")
        ttl_tbl = Table(title="4. Protection volatile-lru (TTL)")
        ttl_tbl.add_column("Clé")
        ttl_tbl.add_column("TTL")
        ttl_tbl.add_column("Évinçable sous pression ?")
        ttl_tbl.add_row("blacklist:accounts", str(bl_ttl), "[green]NON (permanente)[/green]")
        ttl_tbl.add_row(f"vel:{acc}", f"{vel_ttl}s", "[yellow]OUI (volatile-lru)[/yellow]")
        ttl_tbl.add_row(f"dedup:{tx_id}", f"{dedup_ttl}s", "[yellow]OUI (volatile-lru)[/yellow]")
        console.print(ttl_tbl)
    finally:
        if keys_to_clean:
            r.delete(*keys_to_clean)
        r.close()


if __name__ == "__main__":
    main()
