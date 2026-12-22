"""Tests comparing naive leaky services against BoundedEventPipeline."""

from __future__ import annotations

import asyncio
import gc
import tracemalloc
import unittest

from async_backpressure import (
    BoundedEventPipeline,
    NaiveRetainedTaskService,
    NaiveUnboundedQueueService,
    WebhookEvent,
)


class TestNaiveVsBounded(unittest.TestCase):
    def test_naive_retained_service_leaks_memory_after_drain(self) -> None:
        async def scenario() -> tuple[int, int, int]:
            gc.collect()
            tracemalloc.start()
            base_cur, _ = tracemalloc.get_traced_memory()

            svc = NaiveRetainedTaskService(downstream_latency_s=0.002)
            for i in range(400):
                await svc.submit(WebhookEvent.make(i, payload_bytes=8_192))
            await svc.drain()
            gc.collect()

            after_cur, _ = tracemalloc.get_traced_memory()
            tracemalloc.stop()
            retained = after_cur - base_cur
            return svc.stats.processed, svc.retained_task_count, retained

        processed, retained_tasks, retained_bytes = asyncio.run(scenario())
        self.assertEqual(processed, 400)
        self.assertEqual(retained_tasks, 400)
        # 400 * 8 KiB = ~3.2 MiB still pinned in RAM after drain().
        self.assertGreater(retained_bytes, 2_500_000)

    def test_unbounded_queue_grows_past_worker_count(self) -> None:
        async def scenario() -> tuple[int, int, int]:
            svc = NaiveUnboundedQueueService(worker_count=4, downstream_latency_s=0.02)
            await svc.start()
            for i in range(100):
                await svc.submit(WebhookEvent.make(i, payload_bytes=1_024))
            await svc.close()
            return svc.stats.processed, svc.stats.max_queue_depth, svc.stats.max_in_flight

        processed, max_q, max_in_flight = asyncio.run(scenario())
        self.assertEqual(processed, 100)
        self.assertGreater(max_q, 50)
        self.assertLessEqual(max_in_flight, 4)

    def test_bounded_pipeline_caps_queue_concurrency_and_memory(self) -> None:
        async def scenario() -> tuple[int, int, int, int, int]:
            gc.collect()
            tracemalloc.start()
            tracemalloc.reset_peak()
            base_cur, _ = tracemalloc.get_traced_memory()

            pipe = BoundedEventPipeline(
                max_queue_size=16,
                worker_count=8,
                max_concurrency=4,
                overflow_policy="block",
                downstream_latency_s=0.005,
            )
            async with pipe:
                for i in range(400):
                    accepted = await pipe.submit(WebhookEvent.make(i, payload_bytes=8_192))
                    self.assertTrue(accepted)

            gc.collect()
            after_cur, peak_bytes = tracemalloc.get_traced_memory()
            tracemalloc.stop()
            return (
                pipe.stats.processed,
                pipe.stats.max_queue_depth,
                pipe.stats.max_in_flight,
                peak_bytes - base_cur,
                max(0, after_cur - base_cur),
            )

        processed, max_q, max_in_flight, peak_delta, retained_delta = asyncio.run(
            scenario()
        )
        self.assertEqual(processed, 400)
        self.assertLessEqual(max_q, 16)
        self.assertLessEqual(max_in_flight, 4)
        # Peak stays far below 400 * 8 KiB (~3.2 MiB); retained stays tiny.
        self.assertLess(peak_delta, 1_500_000)
        self.assertLess(retained_delta, 250_000)


if __name__ == "__main__":
    unittest.main()
