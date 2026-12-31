"""Resilient API client: cursor pagination, retries with exponential
backoff + seeded jitter, 429 handling that honours Retry-After.

Stdlib urllib only, so the same code points at the local mock API or a
real API (set base_url + API_TOKEN env var). Every HTTP attempt is
recorded in `attempt_log` - that log is the proof retries happened.
"""
from __future__ import annotations

import json
import os
import random
import time
import urllib.error
import urllib.parse
import urllib.request

RETRYABLE = {429, 500, 502, 503, 504}


class ApiError(RuntimeError):
    pass


class OrdersClient:
    def __init__(self, base_url: str, page_size: int = 25, max_retries: int = 5,
                 backoff_base: float = 0.05, retry_after_cap: float = 5.0,
                 timeout: float = 10.0, seed: int = 41,
                 token: str | None = None, sleep=time.sleep):
        self.base_url = base_url.rstrip("/")
        self.page_size = page_size
        self.max_retries = max_retries
        self.backoff_base = backoff_base
        self.retry_after_cap = retry_after_cap
        self.timeout = timeout
        self.token = token if token is not None else os.environ.get("API_TOKEN")
        self.sleep = sleep
        self._rng = random.Random(seed)  # seeded jitter = reproducible waits
        self.attempt_log: list[dict] = []

    def _backoff(self, attempt: int) -> float:
        """Exponential backoff: base * 2^attempt + jitter in [0, base)."""
        return round(self.backoff_base * (2 ** attempt)
                     + self._rng.uniform(0, self.backoff_base), 4)

    def _get_page(self, cursor: str, since: str | None) -> dict:
        params = {"limit": self.page_size, "cursor": cursor}
        if since:
            params["since"] = since
        url = f"{self.base_url}/orders?{urllib.parse.urlencode(params)}"
        headers = {"Accept": "application/json"}
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"

        for attempt in range(self.max_retries + 1):
            status, wait, note = None, 0.0, ""
            try:
                req = urllib.request.Request(url, headers=headers)
                with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                    status = resp.status
                    payload = json.loads(resp.read().decode("utf-8"))
                if not isinstance(payload.get("data"), list):
                    raise ValueError("payload has no data list")
                self.attempt_log.append({"cursor": cursor, "attempt": attempt + 1,
                                         "status": status, "wait_s": 0.0, "note": "ok"})
                return payload
            except urllib.error.HTTPError as e:
                status = e.code
                if status not in RETRYABLE:
                    self.attempt_log.append({"cursor": cursor, "attempt": attempt + 1,
                                             "status": status, "wait_s": 0.0,
                                             "note": "non-retryable"})
                    raise ApiError(f"HTTP {status} for cursor={cursor}") from e
                if status == 429:
                    # Honour Retry-After (seconds form); cap it so a hostile
                    # or buggy server cannot stall the pipeline forever.
                    raw = e.headers.get("Retry-After") if e.headers else None
                    try:
                        wait = min(float(raw), self.retry_after_cap) if raw else self._backoff(attempt)
                    except ValueError:
                        wait = self._backoff(attempt)
                    note = f"429 Retry-After={raw}"
                else:
                    wait, note = self._backoff(attempt), f"HTTP {status} backoff"
            except (ValueError, json.JSONDecodeError) as e:
                status, wait, note = "malformed_json", self._backoff(attempt), str(e)[:60]
            except urllib.error.URLError as e:
                status, wait, note = "connection_error", self._backoff(attempt), str(e)[:60]

            if attempt == self.max_retries:
                self.attempt_log.append({"cursor": cursor, "attempt": attempt + 1,
                                         "status": status, "wait_s": 0.0,
                                         "note": "retries exhausted"})
                raise ApiError(f"gave up after {attempt + 1} attempts "
                               f"(cursor={cursor}, last={status})")
            self.attempt_log.append({"cursor": cursor, "attempt": attempt + 1,
                                     "status": status, "wait_s": wait, "note": note})
            self.sleep(wait)
        raise AssertionError("unreachable")

    def fetch_all(self, since: str | None = None, max_pages: int = 1000) -> list[dict]:
        """Follow next_cursor until has_more is false. Guards against a
        server that loops cursors forever."""
        records, cursor, seen = [], "0", set()
        for _ in range(max_pages):
            if cursor in seen:
                raise ApiError(f"cursor loop detected at {cursor}")
            seen.add(cursor)
            page = self._get_page(cursor, since)
            records.extend(page["data"])
            if not page.get("has_more"):
                return records
            cursor = page.get("next_cursor")
            if cursor is None:
                raise ApiError("has_more=true but next_cursor is null")
        raise ApiError(f"exceeded max_pages={max_pages}")
