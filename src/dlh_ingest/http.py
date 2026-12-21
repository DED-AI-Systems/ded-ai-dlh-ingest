"""Cliente HTTP compartilhado: timeout, User-Agent identificável e retry com backoff."""

from __future__ import annotations

import logging
import time
from collections.abc import Callable

import httpx

from dlh_ingest.config import Settings

log = logging.getLogger(__name__)

RETRYABLE_STATUS = {408, 425, 429, 500, 502, 503, 504}


def build_client(settings: Settings, **kwargs) -> httpx.Client:
    return httpx.Client(
        headers={"User-Agent": settings.user_agent},
        timeout=httpx.Timeout(settings.http_timeout_s, connect=30),
        follow_redirects=True,
        **kwargs,
    )


def is_retryable(exc: BaseException) -> bool:
    if isinstance(exc, httpx.HTTPStatusError):
        return exc.response.status_code in RETRYABLE_STATUS
    return isinstance(exc, (httpx.TransportError, ConnectionError, TimeoutError))


def with_retry[T](fn: Callable[[], T], *, attempts: int, what: str, base_delay_s: float = 2.0) -> T:
    """Executa fn com backoff exponencial para erros transitórios (rede, 429, 5xx)."""
    for attempt in range(1, attempts + 1):
        try:
            return fn()
        except Exception as exc:
            if attempt == attempts or not is_retryable(exc):
                raise
            delay = base_delay_s * 2 ** (attempt - 1)
            log.warning(
                "falha em %s (tentativa %d/%d): %s; nova tentativa em %.0fs",
                what,
                attempt,
                attempts,
                exc,
                delay,
            )
            time.sleep(delay)
    raise AssertionError("inalcançável")
