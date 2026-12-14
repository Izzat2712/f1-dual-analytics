from __future__ import annotations

import json
import logging
import time
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from http.client import HTTPException as HTTPProtocolError
from urllib.error import HTTPError

from ..core import cache
from ..core.rate_limit import RateLimitExceeded
from ..season_data import retry_delay

logger = logging.getLogger(__name__)
RETRYABLE_STATUS = {429, 500, 502, 503, 504}


class ProviderError(OSError):
    def __init__(self, reason: str, status: int | None = None):
        super().__init__(f"Provider HTTP {status}" if status else f"Provider {reason}")
        self.reason = reason
        self.status = status


@dataclass(frozen=True)
class RequestScope:
    season: int
    revision: tuple | None
    deadline: float


_scope = ContextVar[RequestScope | None]("provider_scope", default=None)


@contextmanager
def request_scope(season: int, *, seconds: float = 22):
    active = _scope.get()
    if active is not None and active.season == season:
        yield active.revision
        return
    revision = cache.season_revision(season)
    deadline = time.monotonic() + seconds
    token = _scope.set(RequestScope(season, revision, min(deadline, active.deadline) if active else deadline))
    try:
        yield revision
    finally:
        _scope.reset(token)


def revision_key():
    active = _scope.get()
    return (active.season, active.revision) if active else None


def request_deadline(seconds: float) -> float:
    active = _scope.get()
    deadline = time.monotonic() + seconds
    return min(active.deadline, deadline) if active else deadline


def read_json(open_url, request, *, limiter, deadline, timeout, attempts, max_bytes=None):
    for attempt in range(attempts):
        try:
            limiter.acquire(deadline)
        except RateLimitExceeded as exc:
            raise ProviderError(str(exc)) from None
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise ProviderError("request budget exhausted")
        try:
            with open_url(request, timeout=min(timeout, remaining)) as response:
                if max_bytes is None:
                    return json.load(response)
                body = response.read(max_bytes + 1)
                if len(body) > max_bytes:
                    raise ProviderError("response too large")
                return json.loads(body)
        except ProviderError:
            raise
        except HTTPError as exc:
            status = exc.code
            header = exc.headers.get("Retry-After") if exc.headers else None
            exc.close()
            failure = ProviderError("HTTP error", status)
            delay = retry_delay(header, attempt)
            if status == 429 or (status in RETRYABLE_STATUS and header):
                limiter.defer(delay)
            if status not in RETRYABLE_STATUS:
                raise failure from None
        except (OSError, ValueError, HTTPProtocolError) as exc:
            failure = ProviderError(type(exc).__name__)
            delay = 0.35 * (attempt + 1)
        if attempt + 1 == attempts or time.monotonic() + delay >= deadline:
            raise failure from None
        time.sleep(delay)


@dataclass(frozen=True)
class FailedRequest:
    reason: str
    status: int | None


def cached_request(store, key, loader, *, provider, operation, deadline, has_rows=bool):
    def load():
        try:
            return loader()
        except ProviderError as exc:
            logger.warning("%s %s unavailable (%s)", provider, operation, exc)
            return FailedRequest(exc.reason, exc.status)

    def ttl_for(value):
        if isinstance(value, FailedRequest):
            return 0 if value.reason == "request budget exhausted" else cache.NEGATIVE_TTL
        return cache.available_ttl(has_rows(value), store.ttl)

    try:
        result = store.load(
            (revision_key(), key), load, ttl_for=ttl_for,
            wait_timeout=max(0, deadline - time.monotonic()),
        )
    except TimeoutError:
        raise ProviderError("request budget exhausted") from None
    if isinstance(result, FailedRequest):
        raise ProviderError(result.reason, result.status)
    return result
