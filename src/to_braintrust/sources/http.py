from __future__ import annotations

import asyncio
import random
import time
from collections import deque
from collections.abc import Awaitable, Callable
from email.utils import parsedate_to_datetime
from typing import Any

import httpx

RetryCallback = Callable[..., Awaitable[None] | None]


class SlidingWindowRateLimiter:
    """Coordinate a fixed number of requests across a rolling time window."""

    def __init__(
        self,
        limit: int,
        period_seconds: float,
        *,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self.limit = limit
        self.period_seconds = period_seconds
        self.clock = clock
        self.sleep = sleep
        self.timestamps: deque[float] = deque()
        self.lock = asyncio.Lock()

    async def acquire(self) -> None:
        while True:
            async with self.lock:
                now = self.clock()
                while self.timestamps and now - self.timestamps[0] >= self.period_seconds:
                    self.timestamps.popleft()
                if len(self.timestamps) < self.limit:
                    self.timestamps.append(now)
                    return
                delay = self.timestamps[0] + self.period_seconds - now + 0.05
            await self.sleep(delay)


class HttpSource:
    """Bounded, retrying HTTP transport shared by REST-based connectors."""

    def __init__(
        self,
        *,
        base_url: str,
        headers: dict[str, str],
        timeout: float,
        attempts: int,
        workers: int,
        on_retry: RetryCallback | None = None,
    ) -> None:
        self.client = httpx.AsyncClient(
            base_url=base_url.rstrip("/"),
            headers=headers,
            timeout=timeout,
        )
        self.attempts = attempts
        self.slots = asyncio.Semaphore(workers)
        self.on_retry = on_retry
        self.cooldown_lock = asyncio.Lock()
        self.next_request_at = 0.0

    async def close(self) -> None:
        await self.client.aclose()

    async def request(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        json: Any = None,
    ) -> dict[str, Any] | list[Any]:
        for attempt in range(1, self.attempts + 1):
            await self._wait_for_cooldown()
            try:
                async with self.slots:
                    response = await self.client.request(method, path, params=params, json=json)
                if response.status_code < 400:
                    return response.json()
                if response.status_code not in {408, 409, 425, 429, 500, 502, 503, 504}:
                    _raise_for_status(response)
                reason = f"HTTP {response.status_code}"
                retry_after = _retry_delay(response.headers)
            except (httpx.TimeoutException, httpx.NetworkError) as exc:
                reason = type(exc).__name__
                retry_after = None
            if attempt >= self.attempts:
                raise RuntimeError(
                    f"{method} {path} failed after {self.attempts} attempts ({reason})"
                )
            delay = retry_after or min(30.0, 0.5 * (2 ** (attempt - 1)))
            delay *= random.uniform(0.8, 1.2)
            await self._pause_requests(delay)
            if self.on_retry:
                result = self.on_retry(delay=delay, reason=reason, attempt=attempt + 1)
                if isinstance(result, Awaitable):
                    await result
            await asyncio.sleep(delay)
        raise AssertionError("retry loop exhausted")

    async def _wait_for_cooldown(self) -> None:
        while True:
            async with self.cooldown_lock:
                delay = self.next_request_at - time.monotonic()
            if delay <= 0:
                return
            await asyncio.sleep(delay)

    async def _pause_requests(self, delay: float) -> None:
        async with self.cooldown_lock:
            self.next_request_at = max(
                self.next_request_at,
                time.monotonic() + delay,
            )


def _retry_after(value: str | None) -> float | None:
    if not value:
        return None
    try:
        return max(0.0, float(value))
    except ValueError:
        try:
            return max(0.0, parsedate_to_datetime(value).timestamp() - time.time())
        except (TypeError, ValueError):
            return None


def _retry_delay(headers: httpx.Headers) -> float | None:
    if delay := _retry_after(headers.get("retry-after")):
        return delay
    for name in ("x-ratelimit-reset", "x-rate-limit-reset", "ratelimit-reset"):
        if delay := _rate_limit_reset(headers.get(name)):
            return delay
    return None


def _raise_for_status(response: httpx.Response) -> None:
    try:
        response.raise_for_status()
    except httpx.HTTPStatusError as exc:
        detail = _problem_detail(response)
        message = str(exc)
        if detail:
            message = f"{message}: {detail}"
        raise httpx.HTTPStatusError(
            message,
            request=exc.request,
            response=exc.response,
        ) from exc


def _problem_detail(response: httpx.Response) -> str | None:
    content_type = response.headers.get("content-type", "").lower()
    if "json" not in content_type:
        return None
    try:
        body = response.json()
    except ValueError:
        return None
    if not isinstance(body, dict):
        return None
    parts = []
    for key in ("title", "detail", "message", "error"):
        value = body.get(key)
        if isinstance(value, str) and value and value not in parts:
            parts.append(value)
    if not parts:
        return None
    return ": ".join(parts)[:1000]


def _rate_limit_reset(value: str | None) -> float | None:
    if not value:
        return None
    try:
        reset = float(value)
    except ValueError:
        return None
    # Vendors use either Unix seconds, Unix milliseconds, or relative seconds.
    if reset > 1_000_000_000_000:
        reset /= 1000
    if reset > 1_000_000_000:
        return max(0.0, reset - time.time())
    return max(0.0, reset)
