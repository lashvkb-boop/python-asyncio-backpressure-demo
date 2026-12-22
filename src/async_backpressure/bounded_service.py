"""Production-safe bounded asyncio pipeline with structured concurrency.

Combines:
- Bounded ``asyncio.Queue(maxsize=...)`` to cap buffered memory strictly.
- ``asyncio.TaskGroup`` (Python 3.11+) for structured worker lifecycle and
  guaranteed cancellation propagation on fatal errors.
- ``asyncio.Semaphore(max_concurrency)`` to enforce an explicit downstream
  concurrency budget independent of worker topology.
- Configurable backpressure vs. fast-fail load shedding (``enqueue_timeout_s``).
- Graceful shutdown draining accepted events cleanly without dropping work.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable
from typing import Literal

from .models import ServiceStats, WebhookEvent
from .naive_service import default_downstream_handler

EventHandler = Callable[[WebhookEvent], Awaitable[None]]
OverflowPolicy = Literal["block", "shed"]


class PipelineOverloadedError(RuntimeError):
    """Raised when load-shedding rejects an event because the queue is full."""


class BoundedEventPipeline:
    """Bounded producer-consumer webhook pipeline managed by asyncio.TaskGroup.

    Use as an async context manager::

        async with BoundedEventPipeline(max_queue_size=128, max_concurrency=32) as pipe:
            await pipe.submit(event)

    On context exit, the pipeline sends shutdown sentinels, drains all accepted
    events cleanly, and exits the ``TaskGroup`` cleanly.
    """

    def __init__(
        self,
        *,
        max_queue_size: int = 128,
        worker_count: int = 32,
        max_concurrency: int = 32,
        overflow_policy: OverflowPolicy = "block",
        enqueue_timeout_s: float = 0.02,
        handler: EventHandler | None = None,
        downstream_latency_s: float = 0.025,
        on_item_error: Callable[[WebhookEvent, Exception], None] | None = None,
        record_latencies: bool = True,
    ) -> None:
        if max_queue_size <= 0:
            raise ValueError("max_queue_size must be a positive integer")
        if worker_count <= 0 or max_concurrency <= 0:
            raise ValueError("worker_count and max_concurrency must be positive")

        self._max_queue_size = max_queue_size
        self._worker_count = worker_count
        self._overflow_policy: OverflowPolicy = overflow_policy
        self._enqueue_timeout_s = enqueue_timeout_s
        self._handler = handler
        self._downstream_latency_s = downstream_latency_s
        self._on_item_error = on_item_error
        self._record_latencies = record_latencies

        self._queue: asyncio.Queue[WebhookEvent | None] = asyncio.Queue(
            maxsize=max_queue_size
        )
        self._semaphore = asyncio.Semaphore(max_concurrency)
        self._task_group: asyncio.TaskGroup | None = None
        self._closing = False
        self._in_flight = 0
        self.stats = ServiceStats()

    async def __aenter__(self) -> "BoundedEventPipeline":
        self._closing = False
        self._task_group = asyncio.TaskGroup()
        await self._task_group.__aenter__()
        for idx in range(self._worker_count):
            self._task_group.create_task(
                self._worker(idx), name=f"bounded-worker-{idx}"
            )
        return self

    async def __aexit__(self, exc_type, exc, tb) -> bool | None:
        self._closing = True
        assert self._task_group is not None
        if exc_type is None:
            # Normal exit: push one sentinel per worker so every accepted item
            # finishes cleanly before the TaskGroup closes.
            for _ in range(self._worker_count):
                await self._queue.put(None)
            await self._queue.join()
        return await self._task_group.__aexit__(exc_type, exc, tb)

    async def submit(self, event: WebhookEvent) -> bool:
        """Accept an event under the configured backpressure policy.

        Returns ``True`` if accepted. When ``overflow_policy="shed"``, returns
        ``False`` (and increments ``stats.rejected``) if the queue remains full
        beyond ``enqueue_timeout_s`` — allowing callers to reply HTTP 429/503.
        """
        if self._closing:
            raise RuntimeError("Cannot submit events after shutdown has started")

        if self._overflow_policy == "block":
            # Blocking backpressure: slow down the producer when the queue hits
            # maxsize so memory stays bounded by O(max_queue_size + max_concurrency).
            await self._queue.put(event)
        else:
            # Load shedding: wait briefly for a slot, then reject fast so p99
            # latency stays predictable under sustained overload.
            try:
                if self._enqueue_timeout_s <= 0:
                    self._queue.put_nowait(event)
                else:
                    await asyncio.wait_for(
                        self._queue.put(event), timeout=self._enqueue_timeout_s
                    )
            except (asyncio.QueueFull, TimeoutError):
                self.stats.rejected += 1
                return False

        self.stats.accepted += 1
        qsize = self._queue.qsize()
        if qsize > self.stats.max_queue_depth:
            self.stats.max_queue_depth = qsize
        return True

    async def submit_or_raise(self, event: WebhookEvent) -> None:
        """Convenience wrapper that raises PipelineOverloadedError when shed."""
        accepted = await self.submit(event)
        if not accepted:
            raise PipelineOverloadedError(
                f"Pipeline saturated (queue maxsize={self._max_queue_size})"
            )

    async def _worker(self, worker_id: int) -> None:
        while True:
            event = await self._queue.get()
            if event is None:
                self._queue.task_done()
                return

            try:
                async with self._semaphore:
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
                        if self._record_latencies:
                            self.stats.latencies_ms.append(
                                (time.perf_counter() - event.enqueued_at) * 1000.0
                            )
                    except asyncio.CancelledError:
                        # Never swallow cancellation inside structured concurrency.
                        raise
                    except Exception as err:
                        # Isolate transient per-event failures so a single bad
                        # payload does not tear down the entire TaskGroup.
                        self.stats.failed += 1
                        if self._on_item_error is not None:
                            self._on_item_error(event, err)
                    finally:
                        self._in_flight -= 1
            finally:
                self._queue.task_done()
