"""Small Infrai queue client with envelope-aware retries."""

from __future__ import annotations

import os
import time
from dataclasses import dataclass
from email.utils import parsedate_to_datetime
from types import SimpleNamespace
from typing import Any, Callable

import requests


BASE_URL = "https://api.infrai.cc"


@dataclass(frozen=True)
class InfraiError(Exception):
    code: str
    detail: dict[str, Any]
    status_code: int

    def __str__(self) -> str:
        return f"{self.code}: {self.detail.get('message', 'request rejected')}"


class InfraiClient:
    def __init__(
        self,
        api_key: str | None = None,
        session: requests.Session | None = None,
        sleep: Callable[[float], None] = time.sleep,
        max_attempts: int = 4,
    ) -> None:
        self._api_key = api_key or os.environ["INFRAI_API_KEY"]
        self._session = session or requests.Session()
        self._sleep = sleep
        self._max_attempts = max_attempts
        self.queue = SimpleNamespace(consume=self.consume, ack=self.ack)

    def consume(self, *, queue: str, max_messages: int, visibility_timeout: int) -> dict[str, Any]:
        return self._request(
            method="POST",
            path="/v1/queue/consume",
            payload={
                "queue": queue,
                "max_messages": max_messages,
                "visibility_timeout": visibility_timeout,
            },
        )

    def ack(self, *, queue: str, message_id: str) -> dict[str, Any]:
        return self._request(
            method="POST",
            path="/v1/queue/ack",
            payload={"queue": queue, "message_id": message_id},
            idempotency_key=f"ack-{message_id}",
        )

    def _request(
        self,
        *,
        method: str,
        path: str,
        payload: dict[str, Any],
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        headers = {"Authorization": f"Bearer {self._api_key}"}
        if idempotency_key:
            headers["Idempotency-Key"] = idempotency_key

        for attempt in range(self._max_attempts):
            response = self._session.request(
                method=method,
                url=f"{BASE_URL}{path}",
                json=payload,
                headers=headers,
                timeout=30,
            )
            envelope = response.json()
            if response.status_code == 429 and attempt + 1 < self._max_attempts:
                self._sleep(self._retry_delay(response.headers.get("Retry-After"), attempt))
                continue
            if not envelope.get("ok"):
                error = envelope.get("error") or {}
                raise InfraiError(
                    str(error.get("code") or response.status_code),
                    error,
                    response.status_code,
                )
            response.raise_for_status()
            return envelope.get("data") or {}
        raise RuntimeError("request did not produce a result")

    @staticmethod
    def _retry_delay(retry_after: str | None, attempt: int) -> float:
        if retry_after:
            try:
                return max(0.0, float(retry_after))
            except ValueError:
                try:
                    return max(
                        0.0,
                        (parsedate_to_datetime(retry_after) - parsedate_to_datetime(
                            time.strftime("%a, %d %b %Y %H:%M:%S GMT", time.gmtime())
                        )).total_seconds(),
                    )
                except (TypeError, ValueError, OverflowError):
                    pass
        return float(2**attempt)
