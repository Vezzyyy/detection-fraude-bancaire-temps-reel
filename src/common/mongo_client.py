"""Client MongoDB résilient pour le Replica Set 3 nœuds (`rs0`).

- Si les noms DNS internes (`mongo-1`, `mongo-2`, `mongo-3`) se résolvent
  hors Windows (dans le réseau Docker), utilise le driver PyMongo SDAM natif
  avec `replicaSet=rs0`.
- Sur Windows, utilise `MongoReplicaRouter` sans tenter de résoudre les noms
  Docker-only, ce qui évite le délai DNS du résolveur système. Il ouvre des
  connexions directes vers `localhost:27027/27028/27029`,
  découvre dynamiquement le `PRIMARY` / les `SECONDARY` via `hello`,
  bascule automatiquement en cas de failover et force `WriteConcern(w="majority")`.
"""

from __future__ import annotations

import socket
import sys
import threading
import time
from collections.abc import Callable
from typing import Any, TypeVar

from pymongo import MongoClient, ReadPreference, WriteConcern
from pymongo.database import Database
from pymongo.errors import (
    AutoReconnect,
    ConnectionFailure,
    NetworkTimeout,
    NotPrimaryError,
    PyMongoError,
    ServerSelectionTimeoutError,
)

from src.config.settings import Settings

T = TypeVar("T")

FAILOVER_ERRORS = (
    NotPrimaryError,
    AutoReconnect,
    NetworkTimeout,
    ServerSelectionTimeoutError,
    ConnectionFailure,
)


def _can_resolve_internal_rs() -> bool:
    if sys.platform.startswith("win"):
        return False
    try:
        socket.getaddrinfo("mongo-1", 27017)
        return True
    except OSError:
        return False


class MongoReplicaRouter:
    """Façade unifiée supportant SDAM natif et repli multi-nœuds Windows."""

    def __init__(self, settings: Settings, read_preference: str = "primaryPreferred") -> None:
        self.settings = settings
        self.read_preference = read_preference
        self._lock = threading.Lock()
        self._native_mode = _can_resolve_internal_rs()
        self._native_client: MongoClient | None = None
        self._direct_clients: dict[int, MongoClient] = {}
        self._primary_port: int | None = None

        if self._native_mode:
            rp = (
                ReadPreference.SECONDARY_PREFERRED
                if read_preference == "secondaryPreferred"
                else ReadPreference.PRIMARY_PREFERRED
            )
            self._native_client = MongoClient(
                settings.mongo_uri_internal,
                serverSelectionTimeoutMS=5000,
                connectTimeoutMS=3000,
                socketTimeoutMS=10000,
                retryWrites=True,
                w="majority",
                read_preference=rp,
            )
        else:
            for port in settings.mongo_ports:
                uri = (
                    f"mongodb://{settings.mongo_user}:{settings.mongo_password}"
                    f"@127.0.0.1:{port}/{settings.mongo_db}"
                    f"?authSource=admin&directConnection=true&retryWrites=true&w=majority"
                )
                self._direct_clients[port] = MongoClient(
                    uri,
                    serverSelectionTimeoutMS=2500,
                    connectTimeoutMS=2000,
                    socketTimeoutMS=8000,
                    retryWrites=True,
                )
            self._discover_primary()

    @property
    def mode(self) -> str:
        return "native-sdam" if self._native_mode else "direct-router"

    def _discover_primary(self) -> int | None:
        for port, client in self._direct_clients.items():
            try:
                info = client.admin.command("hello")
                if info.get("isWritablePrimary"):
                    self._primary_port = port
                    return port
            except PyMongoError:
                continue
        self._primary_port = None
        return None

    def get_primary_name(self) -> str | None:
        if self._native_mode and self._native_client is not None:
            try:
                info = self._native_client.admin.command("hello")
                return info.get("primary") or info.get("me")
            except PyMongoError:
                return None
        with self._lock:
            port = self._discover_primary()
            return f"127.0.0.1:{port}" if port else None

    def _get_write_client(self) -> MongoClient:
        if self._native_mode and self._native_client is not None:
            return self._native_client
        with self._lock:
            if self._primary_port is None:
                self._discover_primary()
            if self._primary_port is not None:
                return self._direct_clients[self._primary_port]
        raise ServerSelectionTimeoutError("Aucun nœud PRIMARY MongoDB disponible dans rs0.")

    def _get_secondary_client(self) -> MongoClient:
        if self._native_mode and self._native_client is not None:
            return self._native_client
        for _port, client in self._direct_clients.items():
            try:
                info = client.admin.command("hello")
                if info.get("secondary"):
                    return client
            except PyMongoError:
                continue
        return self._get_write_client()

    def get_database(self, secondary: bool = False) -> Database:
        client = self._get_secondary_client() if secondary else self._get_write_client()
        wc = WriteConcern(w="majority", wtimeout=5000)
        return client.get_database(self.settings.mongo_db, write_concern=wc)

    def execute_with_failover(
        self,
        operation: Callable[[Database], T],
        max_wait_s: float = 25.0,
        secondary: bool = False,
    ) -> T:
        """Exécute `operation(db)` en tolérant une élection de PRIMARY en direct."""
        deadline = time.monotonic() + max_wait_s
        last_exc: Exception | None = None
        while time.monotonic() < deadline:
            try:
                db = self.get_database(secondary=secondary)
                return operation(db)
            except FAILOVER_ERRORS as exc:
                last_exc = exc
                if not self._native_mode:
                    with self._lock:
                        self._primary_port = None
                        self._discover_primary()
                time.sleep(0.35)
        assert last_exc is not None
        raise last_exc

    def replica_status(self) -> dict[str, Any]:
        """Retourne l'état `replSetGetStatus` en interrogeant n'importe quel nœud vivant."""
        clients = (
            [self._native_client]
            if self._native_mode and self._native_client is not None
            else list(self._direct_clients.values())
        )
        for client in clients:
            try:
                raw = client.admin.command("replSetGetStatus")
                members = []
                for m in raw.get("members", []):
                    members.append(
                        {
                            "id": m.get("_id"),
                            "name": m.get("name"),
                            "stateStr": m.get("stateStr"),
                            "health": m.get("health"),
                            "pingMs": m.get("pingMs"),
                            "optimeDate": str(m.get("optimeDate")),
                        }
                    )
                return {"set": raw.get("set"), "mode": self.mode, "members": members}
            except PyMongoError:
                continue
        return {"set": self.settings.mongo_rs_name, "mode": self.mode, "members": []}

    def ping(self) -> bool:
        try:
            self.execute_with_failover(lambda db: db.command("ping"), max_wait_s=4.0)
            return True
        except PyMongoError:
            return False

    def close(self) -> None:
        if self._native_client is not None:
            self._native_client.close()
        for c in self._direct_clients.values():
            c.close()
