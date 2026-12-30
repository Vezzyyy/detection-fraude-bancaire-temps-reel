"""Client Redis et chargement des scripts Lua atomiques."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import redis
from redis.backoff import NoBackoff
from redis.retry import Retry

from src.config.settings import Settings

LUA_DIR = Path(__file__).resolve().parents[1] / "consumers" / "redis_lua"


def connect_redis(
    settings: Settings,
    decode_responses: bool = True,
    socket_connect_timeout: float = 5.0,
    socket_timeout: float = 5.0,
    retry_on_timeout: bool | None = None,
    max_retries: int | None = None,
) -> redis.Redis:
    options: dict[str, Any] = {
        "host": settings.redis_host,
        "port": settings.redis_port,
        "password": settings.redis_password,
        "decode_responses": decode_responses,
        "socket_connect_timeout": socket_connect_timeout,
        "socket_timeout": socket_timeout,
        "health_check_interval": 15,
    }
    if retry_on_timeout is not None:
        options["retry_on_timeout"] = retry_on_timeout
    if max_retries is not None:
        options["retry"] = Retry(NoBackoff(), retries=max_retries)
    return redis.Redis(**options)


def load_lua_script(client: redis.Redis, filename: str) -> Any:
    path = LUA_DIR / filename
    code = path.read_text(encoding="utf-8")
    return client.register_script(code)


def parse_kv_array(raw: list[Any]) -> dict[str, str]:
    """Convertit un retour Lua plat `[k1, v1, k2, v2, ...]` en dictionnaire."""
    return {str(raw[i]): str(raw[i + 1]) for i in range(0, len(raw), 2)}
