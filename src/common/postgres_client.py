"""Client PostgreSQL 17 (profil benchmark uniquement).

Utilise `pg8000.dbapi` (100 % pur Python, compatible Python 3.15 et Windows
Application Control sans DLL native `libpq`/`pq.pyd`).
"""

from __future__ import annotations

from typing import Any

import pg8000.dbapi

from src.config.settings import Settings


def connect_postgres(settings: Settings, autocommit: bool = False) -> Any:
    conn = pg8000.dbapi.connect(
        host=settings.postgres_host,
        port=settings.postgres_port,
        database=settings.postgres_db,
        user=settings.postgres_user,
        password=settings.postgres_password,
        timeout=5,
    )
    conn.autocommit = autocommit
    return conn
