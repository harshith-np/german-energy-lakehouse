"""HTTP client with retries for transient failures."""

import time

import httpx

RETRY_STATUS = {429, 500, 502, 503, 504}


def client() -> httpx.Client:
    return httpx.Client(
        timeout=60,
        follow_redirects=True,
        headers={"User-Agent": "german-energy-lakehouse/0.1"},
        limits=httpx.Limits(max_connections=8),
    )


def get(http: httpx.Client, url: str, attempts: int = 5, backoff: float = 1.0) -> httpx.Response:
    for attempt in range(1, attempts + 1):
        try:
            response = http.get(url)
            if response.status_code not in RETRY_STATUS:
                response.raise_for_status()
                return response
            error: Exception = httpx.HTTPStatusError(
                f"HTTP {response.status_code} for {url}",
                request=response.request,
                response=response,
            )
        except httpx.TransportError as exc:
            error = exc
        if attempt == attempts:
            raise error
        time.sleep(backoff * 2 ** (attempt - 1))
    raise AssertionError("unreachable")
