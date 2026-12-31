"""Lightweight lazy HTTP client context helper shared by REST cloud adapters."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any


@contextmanager
def http_client_ctx(client: Any | None = None, *, timeout: float = 20.0) -> Iterator[Any]:
    """Yield an injected httpx.Client without closing it, or open/close a fresh one."""
    if client is not None:
        yield client
        return
    import httpx

    with httpx.Client(timeout=timeout) as temp_client:
        yield temp_client
