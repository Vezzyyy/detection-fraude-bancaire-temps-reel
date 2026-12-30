"""Collecteur de métriques thread-safe (latences p50/p95/p99, compteurs)."""

from __future__ import annotations

import threading
from collections import deque
from dataclasses import dataclass, field

import numpy as np


def percentiles(values: list[float] | deque[float]) -> dict[str, float]:
    if not values:
        return {"count": 0, "mean_ms": 0.0, "p50_ms": 0.0, "p95_ms": 0.0, "p99_ms": 0.0, "max_ms": 0.0}
    arr = np.asarray(values, dtype=np.float64)
    return {
        "count": int(arr.size),
        "mean_ms": round(float(np.mean(arr)), 3),
        "p50_ms": round(float(np.percentile(arr, 50)), 3),
        "p95_ms": round(float(np.percentile(arr, 95)), 3),
        "p99_ms": round(float(np.percentile(arr, 99)), 3),
        "max_ms": round(float(np.max(arr)), 3),
    }


@dataclass
class ComponentMetrics:
    name: str
    processed: int = 0
    duplicates: int = 0
    errors: int = 0
    dlq_sent: int = 0
    alerts_emitted: int = 0
    _latencies_ms: deque[float] = field(default_factory=lambda: deque(maxlen=50_000))
    _lags_ms: deque[float] = field(default_factory=lambda: deque(maxlen=50_000))
    _lock: threading.Lock = field(default_factory=threading.Lock)

    def record_ok(self, latency_ms: float, lag_ms: float | None = None) -> None:
        with self._lock:
            self.processed += 1
            self._latencies_ms.append(latency_ms)
            if lag_ms is not None and lag_ms >= 0:
                self._lags_ms.append(lag_ms)

    def record_duplicate(self) -> None:
        with self._lock:
            self.duplicates += 1

    def record_error(self) -> None:
        with self._lock:
            self.errors += 1

    def record_dlq(self) -> None:
        with self._lock:
            self.dlq_sent += 1

    def record_alert(self) -> None:
        with self._lock:
            self.alerts_emitted += 1

    def snapshot(self) -> dict:
        with self._lock:
            return {
                "name": self.name,
                "processed": self.processed,
                "duplicates": self.duplicates,
                "errors": self.errors,
                "dlq_sent": self.dlq_sent,
                "alerts_emitted": self.alerts_emitted,
                "latency": percentiles(self._latencies_ms),
                "lag": percentiles(self._lags_ms),
            }
