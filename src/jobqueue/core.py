from __future__ import annotations

import asyncio
import contextlib
import time
import uuid
from collections import Counter
from dataclasses import dataclass, replace
from enum import Enum
from typing import Any, Awaitable, Callable


class JobStatus(str, Enum):
    QUEUED = "queued"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELLED = "cancelled"


@dataclass(slots=True)
class Job:
    id: str
    payload: dict[str, Any]
    status: JobStatus = JobStatus.QUEUED
    attempts: int = 0
    result: Any = None
    error: str | None = None
    created_at: float = 0.0
    started_at: float | None = None
    completed_at: float | None = None


Handler = Callable[[dict[str, Any]], Awaitable[Any]]


class AsyncJobQueue:
    """Run asynchronous jobs with bounded concurrency and retry support."""

    def __init__(
        self,
        handler: Handler,
        *,
        workers: int = 2,
        max_queue_size: int = 100,
        max_retries: int = 2,
        retry_backoff: float = 0.05,
    ) -> None:
        if workers < 1:
            raise ValueError("workers must be at least 1")
        if max_queue_size < 1:
            raise ValueError("max_queue_size must be at least 1")
        if max_retries < 0:
            raise ValueError("max_retries cannot be negative")

        self._handler = handler
        self._worker_count = workers
        self._max_retries = max_retries
        self._retry_backoff = retry_backoff
        self._queue: asyncio.Queue[str | None] = asyncio.Queue(max_queue_size)
        self._jobs: dict[str, Job] = {}
        self._done: dict[str, asyncio.Event] = {}
        self._worker_tasks: list[asyncio.Task[None]] = []
        self._running = False

    async def start(self) -> None:
        if self._running:
            return
        self._running = True
        self._worker_tasks = [
            asyncio.create_task(self._worker(index), name=f"job-worker-{index}")
            for index in range(self._worker_count)
        ]

    async def stop(self, *, drain: bool = True) -> None:
        if not self._running:
            return
        if drain:
            await self._queue.join()
        else:
            for job in self._jobs.values():
                if job.status is JobStatus.QUEUED:
                    job.status = JobStatus.CANCELLED
                    job.completed_at = time.time()
                    self._done[job.id].set()

        for _ in self._worker_tasks:
            await self._queue.put(None)
        await asyncio.gather(*self._worker_tasks)
        self._worker_tasks.clear()
        self._running = False

    async def submit(self, payload: dict[str, Any]) -> str:
        if not self._running:
            raise RuntimeError("queue must be started before submitting jobs")
        job_id = uuid.uuid4().hex
        self._jobs[job_id] = Job(
            id=job_id,
            payload=dict(payload),
            created_at=time.time(),
        )
        self._done[job_id] = asyncio.Event()
        await self._queue.put(job_id)
        return job_id

    def get(self, job_id: str) -> Job:
        try:
            return replace(self._jobs[job_id])
        except KeyError as exc:
            raise KeyError(f"unknown job: {job_id}") from exc

    async def wait(self, job_id: str, *, timeout: float | None = None) -> Job:
        if job_id not in self._done:
            raise KeyError(f"unknown job: {job_id}")
        await asyncio.wait_for(self._done[job_id].wait(), timeout=timeout)
        return self.get(job_id)

    def cancel(self, job_id: str) -> bool:
        job = self._jobs.get(job_id)
        if job is None:
            raise KeyError(f"unknown job: {job_id}")
        if job.status is not JobStatus.QUEUED:
            return False
        job.status = JobStatus.CANCELLED
        job.completed_at = time.time()
        self._done[job_id].set()
        return True

    def metrics(self) -> dict[str, int]:
        counts = Counter(job.status.value for job in self._jobs.values())
        return {
            "total": len(self._jobs),
            "queued": counts[JobStatus.QUEUED.value],
            "running": counts[JobStatus.RUNNING.value],
            "succeeded": counts[JobStatus.SUCCEEDED.value],
            "failed": counts[JobStatus.FAILED.value],
            "cancelled": counts[JobStatus.CANCELLED.value],
        }

    async def __aenter__(self) -> AsyncJobQueue:
        await self.start()
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.stop()

    async def _worker(self, _: int) -> None:
        while True:
            job_id = await self._queue.get()
            try:
                if job_id is None:
                    return

                job = self._jobs[job_id]
                if job.status is JobStatus.CANCELLED:
                    continue

                job.status = JobStatus.RUNNING
                job.attempts += 1
                job.started_at = job.started_at or time.time()

                try:
                    job.result = await self._handler(dict(job.payload))
                except asyncio.CancelledError:
                    job.status = JobStatus.CANCELLED
                    job.completed_at = time.time()
                    self._done[job.id].set()
                    raise
                except Exception as exc:  # Queue boundaries must capture handler errors.
                    job.error = f"{type(exc).__name__}: {exc}"
                    if job.attempts <= self._max_retries:
                        job.status = JobStatus.QUEUED
                        await asyncio.sleep(
                            self._retry_backoff * (2 ** (job.attempts - 1))
                        )
                        await self._queue.put(job.id)
                    else:
                        job.status = JobStatus.FAILED
                        job.completed_at = time.time()
                        self._done[job.id].set()
                else:
                    job.status = JobStatus.SUCCEEDED
                    job.error = None
                    job.completed_at = time.time()
                    self._done[job.id].set()
            finally:
                self._queue.task_done()

    async def abort(self) -> None:
        """Cancel workers immediately. Intended for emergency shutdown paths."""
        for task in self._worker_tasks:
            task.cancel()
        for task in self._worker_tasks:
            with contextlib.suppress(asyncio.CancelledError):
                await task
        self._worker_tasks.clear()
        self._running = False

