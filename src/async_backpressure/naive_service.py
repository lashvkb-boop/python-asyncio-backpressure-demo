"""Naive asyncio service implementations illustrating real production memory bugs.

Includes:
1. ``NaiveRetainedTaskService``: Fire-and-forget ``asyncio.create_task()`` where
   tasks are stored in a list without cleanup (over-correcting the weak-ref GC
   bug), causing permanent memory retention and unbounded downstream concurrency.
2. ``NaiveUnboundedQueueService``: Fixed worker pool consuming from an unbounded
   ``asyncio.Queue()`` (``maxsize=0``), causing burst memory spikes and runaway
   tail latency when producer throughput exceeds worker drain capacity.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable

from .models import ServiceStats, WebhookEvent

EventHandler = Callable[[WebhookEvent], Awaitable[None]]


async def default_downstream_handler(
    event: WebhookEvent, *, latency_s: float = 0.025
) -> None:
    """Simulate an async downstream I/O call (DB insert or HTTP webhook POST)."""
    # Touch payload bytes so the coroutine frame genuinely uses the event buffer.
    _ = len(event.payload)
    await asyncio.sleep(latency_s)


class NaiveRetainedTaskService:
    """Anti-pattern #1: Unbounded create_task() + permanent strong-reference leak.

    Developers frequently read that ``asyncio.create_task()`` holds only a weak
    reference and "fix" it by appending tasks to ``self._tasks`` without ever
    removing finished tasks. Every finished ``Task`` keeps its result, exception
    traceback, and referenced coroutine/closure state alive indefinitely, while
    unbounded spawning also blows past downstream connection limits.
    """

    def __init__(
        self,
        handler: EventHandler | None = None,
        *,
        downstream_latency_s: float = 0.025,
    ) -> None:
        self._handler = handler
        self._downstream_latency_s = downstream_latency_s
        self._tasks: list[asyncio.Task[None]] = []
        self._in_flight = 0
        self.stats = ServiceStats()

    async def submit(self, event: WebhookEvent) -> None:
        """Spawn an untracked-concurrency task and retain it forever."""
        self.stats.accepted += 1
        # BUG 1: No concurrency bound or backpressure.
        # BUG 2: Task is appended to self._tasks and never discarded on completion,
        # pinning completed Task objects (and here, captured closures/results) in RAM.
        task = asyncio.create_task(self._process(event))
        self._tasks.append(task)
        if len(self._tasks) > self.stats.max_queue_depth:
            self.stats.max_queue_depth = len(self._tasks)

    async def _process(self, event: WebhookEvent) -> bytes:
        self._in_flight += 1
        if self._in_flight > self.stats.max_in_flight:
            self.stats.max_in_flight = self._in_flight
        try:
            if self._handler is not None:
                await self._handler(event)
            else:
                await default_downstream_handler(
                    event, latency_s=self._downstream_latency_s
                )
            self.stats.processed += 1
            self.stats.latencies_ms.append(
                (time.perf_counter() - event.enqueued_at) * 1000.0
            )
            # Returning the response/payload mirror makes Task._result retain
            # the buffer as long as the Task object stays in self._tasks — a
            # common pattern in real webhook dispatchers returning response bodies.
            return event.payload
        except Exception:
            self.stats.failed += 1
            raise
        finally:
            self._in_flight -= 1

    async def drain(self) -> None:
        """Wait for all spawned tasks without clearing the retained list."""
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)

    @property
    def retained_task_count(self) -> int:
        return len(self._tasks)


class NaiveUnboundedQueueService:
    """Anti-pattern #2: Fixed workers reading from an unbounded asyncio.Queue().

    Capping worker count protects the downstream database pool, but leaving
    ``asyncio.Queue(maxsize=0)`` unbounded turns every traffic spike into an
    uncontrolled in-memory buffer and drives p99 latency through the roof.
    """

    def __init__(
        self,
        *,
        worker_count: int = 32,
        handler: EventHandler | None = None,
        downstream_latency_s: float = 0.025,
    ) -> None:
        self._worker_count = worker_count
        self._handler = handler
        self._downstream_latency_s = downstream_latency_s
        # BUG: maxsize=0 (the default!) means infinite queue capacity.
        self._queue: asyncio.Queue[WebhookEvent | None] = asyncio.Queue()
        self._workers: list[asyncio.Task[None]] = []
        self._in_flight = 0
        self.stats = ServiceStats()

    async def start(self) -> None:
        self._workers = [
            asyncio.create_task(self._worker(i), name=f"unbounded-worker-{i}")
            for i in range(self._worker_count)
        ]

    async def submit(self, event: WebhookEvent) -> None:
        """Enqueue without blocking — never pushes back on fast producers."""
        self.stats.accepted += 1
        self._queue.put_nowait(event)
        qsize = self._queue.qsize()
        if qsize > self.stats.max_queue_depth:
            self.stats.max_queue_depth = qsize

    async def _worker(self, worker_id: int) -> None:
        while True:
            event = await self._queue.get()
            if event is None:
                self._queue.task_done()
                return
            self._in_flight += 1
            if self._in_flight > self.stats.max_in_flight:
                self.stats.max_in_flight = self._in_flight
            try:
                if self._handler is not None:
                    await self._handler(event)
                else:
                    await default_downstream_handler(
                        event, latency_s=self._downstream_latency_s
                    )
                self.stats.processed += 1
                self.stats.latencies_ms.append(
                    (time.perf_counter() - event.enqueued_at) * 1000.0
                )
            except Exception:
                self.stats.failed += 1
            finally:
                self._in_flight -= 1
                self._queue.task_done()

    async def close(self) -> None:
        for _ in self._workers:
            await self._queue.put(None)
        await self._queue.join()
        await asyncio.gather(*self._workers)
        self._workers.clear()
