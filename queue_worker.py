"""Deadline-aware course delivery with bounded concurrency."""

from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable, Protocol


class QueuePort(Protocol):
    queue: Any


@dataclass(frozen=True)
class CourseDeliveryJob:
    message_id: str
    course_id: str
    learner_id: str
    educator_id: str
    deadline: datetime

    @classmethod
    def from_message(cls, message: dict[str, Any]) -> "CourseDeliveryJob":
        payload = message["payload"]
        deadline = datetime.fromisoformat(str(payload["deadline"]).replace("Z", "+00:00"))
        if deadline.tzinfo is None:
            deadline = deadline.replace(tzinfo=timezone.utc)
        return cls(
            message_id=str(message["message_id"]),
            course_id=str(payload["course_id"]),
            learner_id=str(payload["learner_id"]),
            educator_id=str(payload["educator_id"]),
            deadline=deadline,
        )


@dataclass(frozen=True)
class EducatorReport:
    course_id: str
    learner_id: str
    educator_id: str
    outcome: str
    observed_at: str


class StartRateLimiter:
    def __init__(self, starts_per_second: float, clock: Callable[[], float] = time.monotonic,
                 sleep: Callable[[float], None] = time.sleep) -> None:
        if starts_per_second <= 0:
            raise ValueError("starts_per_second must be positive")
        self._interval = 1.0 / starts_per_second
        self._clock = clock
        self._sleep = sleep
        self._next_start = 0.0
        self._lock = threading.Lock()

    def wait(self) -> None:
        with self._lock:
            now = self._clock()
            delay = max(0.0, self._next_start - now)
            if delay:
                self._sleep(delay)
                now = self._clock()
            self._next_start = max(now, self._next_start) + self._interval


class CourseDeliveryWorker:
    def __init__(
        self,
        client: QueuePort,
        deliver: Callable[[CourseDeliveryJob], None],
        report: Callable[[EducatorReport], None],
        *,
        queue: str,
        concurrency: int = 4,
        starts_per_second: float = 2.0,
        now: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
    ) -> None:
        self._queue = queue
        self._client = client
        self._deliver = deliver
        self._report = report
        self._concurrency = concurrency
        self._now = now
        self._limiter = StartRateLimiter(starts_per_second)

    def run_once(self) -> list[EducatorReport]:
        data = self._client.queue.consume(
            queue=self._queue,
            max_messages=self._concurrency,
            visibility_timeout=60,
        )
        jobs = sorted(
            (CourseDeliveryJob.from_message(item) for item in data.get("messages", [])),
            key=lambda job: job.deadline,
        )
        with ThreadPoolExecutor(max_workers=self._concurrency) as pool:
            futures = []
            for job in jobs:
                self._limiter.wait()
                futures.append(pool.submit(self._handle, job))
            return [future.result() for future in futures]

    def _handle(self, job: CourseDeliveryJob) -> EducatorReport:
        observed = self._now()
        outcome = "deadline_missed"
        if observed <= job.deadline:
            self._deliver(job)
            outcome = "delivered"
        result = EducatorReport(
            course_id=job.course_id,
            learner_id=job.learner_id,
            educator_id=job.educator_id,
            outcome=outcome,
            observed_at=observed.isoformat(),
        )
        self._report(result)
        self._client.queue.ack(queue=self._queue, message_id=job.message_id)
        return result
