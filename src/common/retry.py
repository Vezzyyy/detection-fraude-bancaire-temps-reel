"""Helper de retry avec backoff exponentiel."""

from __future__ import annotations

import time
from collections.abc import Callable


def retry_with_backoff[T](
    fn: Callable[[], T],
    max_retries: int = 3,
    base_backoff_ms: int = 200,
    retryable: tuple[type[BaseException], ...] = (Exception,),
    on_retry: Callable[[int, BaseException], None] | None = None,
) -> T:
    """Exécute `fn` avec jusqu'à `max_retries` tentatives supplémentaires."""
    attempt = 0
    while True:
        try:
            return fn()
        except retryable as exc:
            attempt += 1
            if attempt > max_retries:
                raise
            if on_retry is not None:
                on_retry(attempt, exc)
            delay_s = (base_backoff_ms / 1000.0) * (2 ** (attempt - 1))
            time.sleep(delay_s)
