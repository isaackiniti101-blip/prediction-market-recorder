"""Polite public HTTPS GET with 429 / 5xx backoff."""

from __future__ import annotations

import json
import random
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any

DEFAULT_UA = "emmett-public-collect/0.1 (+research; respect rate limits)"


def get_json(
    url: str,
    params: dict[str, Any] | None = None,
    *,
    timeout: float | None = None,
    max_attempts: int = 6,
    user_agent: str | None = None,
    min_interval_s: float | None = None,
) -> Any:
    if params:
        query = urllib.parse.urlencode(
            {k: v for k, v in params.items() if v is not None}
        )
        url = f"{url}?{query}" if "?" not in url else f"{url}&{query}"

    headers = {"User-Agent": user_agent or DEFAULT_UA, "Accept": "application/json"}
    eff_timeout = 30.0 if timeout is None else timeout
    floor_interval = 0.05 if min_interval_s is None else min_interval_s

    last_error: Exception | None = None
    for attempt in range(max_attempts):
        req = urllib.request.Request(url, headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=eff_timeout) as resp:
                body = resp.read()
            if floor_interval > 0:
                time.sleep(floor_interval + random.uniform(0, floor_interval))
            return json.loads(body.decode("utf-8"))
        except urllib.error.HTTPError as exc:
            last_error = exc
            if exc.code not in {408, 429, 500, 502, 503, 504}:
                raise
            retry_after = exc.headers.get("Retry-After") if exc.headers else None
            if retry_after and retry_after.isdigit():
                time.sleep(float(retry_after))
            else:
                time.sleep(min(60.0, (2**attempt) + random.uniform(0, 0.5)))
        except (TimeoutError, urllib.error.URLError) as exc:
            last_error = exc
            time.sleep(min(60.0, (2**attempt) + random.uniform(0, 0.5)))
    assert last_error is not None
    raise last_error
