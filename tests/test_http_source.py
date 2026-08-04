import httpx

from to_braintrust.sources.http import (
    HttpSource,
    SlidingWindowRateLimiter,
    _problem_detail,
    _rate_limit_reset,
    _retry_delay,
)


async def test_sliding_window_rate_limiter_paces_requests() -> None:
    now = 0.0
    sleeps = []

    async def sleep(delay: float) -> None:
        nonlocal now
        sleeps.append(delay)
        now += delay

    limiter = SlidingWindowRateLimiter(10, 10, clock=lambda: now, sleep=sleep)

    for _ in range(11):
        await limiter.acquire()

    assert sleeps == [10.05]
    assert len(limiter.timestamps) == 1


async def test_http_source_retries_with_shared_cooldown(monkeypatch) -> None:
    now = 0.0
    sleeps = []

    async def sleep(delay):
        nonlocal now
        sleeps.append(delay)
        now += delay

    class Client:
        def __init__(self):
            self.calls = 0

        async def request(self, method, path, **kwargs):
            del method, path, kwargs
            self.calls += 1
            if self.calls == 1:
                return httpx.Response(
                    429,
                    headers={"retry-after": "2"},
                    request=httpx.Request("GET", "https://example.test/data"),
                )
            return httpx.Response(
                200,
                json={"data": []},
                request=httpx.Request("GET", "https://example.test/data"),
            )

        async def aclose(self):
            return None

    monkeypatch.setattr("to_braintrust.sources.http.time.monotonic", lambda: now)
    monkeypatch.setattr("to_braintrust.sources.http.random.uniform", lambda *_: 1.0)
    monkeypatch.setattr("to_braintrust.sources.http.asyncio.sleep", sleep)
    source = HttpSource(
        base_url="https://example.test",
        headers={},
        timeout=1,
        attempts=2,
        workers=2,
    )
    client = Client()
    await source.client.aclose()
    source.client = client

    assert await source.request("GET", "/data") == {"data": []}
    assert client.calls == 2
    assert sleeps == [2.0]
    assert source.next_request_at == 2.0


def test_retry_delay_supports_rate_limit_reset_headers(monkeypatch) -> None:
    monkeypatch.setattr("to_braintrust.sources.http.time.time", lambda: 1_700_000_000)

    assert _retry_delay(httpx.Headers({"x-ratelimit-reset": "1700000012"})) == 12
    assert _retry_delay(httpx.Headers({"x-rate-limit-reset": "7"})) == 7
    assert _retry_delay(httpx.Headers({"ratelimit-reset": "1700000012000"})) == 12
    assert _rate_limit_reset("not-a-number") is None


def test_problem_detail_uses_safe_structured_error_fields() -> None:
    request = httpx.Request("GET", "https://example.com/v2/spaces")
    response = httpx.Response(
        400,
        request=request,
        headers={"content-type": "application/problem+json"},
        json={
            "title": "Invalid request parameters",
            "detail": "limit must be less than or equal to 100",
            "debug": "must not be exposed",
        },
    )

    assert _problem_detail(response) == (
        "Invalid request parameters: limit must be less than or equal to 100"
    )


def test_retry_after_takes_precedence_over_reset_header() -> None:
    headers = httpx.Headers(
        {
            "retry-after": "3",
            "x-ratelimit-reset": "100",
        }
    )

    assert _retry_delay(headers) == 3
