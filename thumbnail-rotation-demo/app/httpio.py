"""Tiny JSON HTTP helper based on the stdlib (used by worker/supervisor/collector)."""
from __future__ import annotations

import json
import time
import urllib.error
import urllib.request
from typing import Any


class HttpError(RuntimeError):
    pass


def request_json(
    method: str,
    url: str,
    payload: dict[str, Any] | None = None,
    timeout: float = 10.0,
    retries: int = 0,
    retry_backoff: float = 0.5,
) -> tuple[int, dict[str, Any]]:
    """Perform a JSON request. Returns (status_code, parsed_json_body).

    Transport errors and 5xx responses are retried with capped exponential
    backoff. 4xx responses are returned immediately so callers can react.
    """
    data: bytes | None = None
    headers = {"Accept": "application/json"}
    if payload is not None:
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"

    last_exc: Exception | None = None
    for attempt in range(retries + 1):
        try:
            req = urllib.request.Request(url, data=data, headers=headers, method=method)
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                raw = resp.read().decode("utf-8", "replace")
                body = json.loads(raw) if raw else {}
                return resp.status, body
        except urllib.error.HTTPError as exc:
            raw = exc.read().decode("utf-8", "replace")
            try:
                body = json.loads(raw) if raw else {}
            except json.JSONDecodeError:
                body = {"raw": raw[:500]}
            if exc.code in (502, 503, 504) and attempt < retries:
                time.sleep(min(retry_backoff * (2**attempt), 5.0))
                continue
            return exc.code, body
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            last_exc = exc
            if attempt < retries:
                time.sleep(min(retry_backoff * (2**attempt), 5.0))
                continue
            raise HttpError(f"{method} {url} transport failed: {exc}") from exc
    raise HttpError(f"{method} {url} failed after retries: {last_exc}")
