"""Tests for load-shedding, per-item error isolation, and graceful shutdown."""

from __future__ import annotations

import asyncio
import unittest

from async_backpressure import (
    BoundedEventPipeline,
    PipelineOverloadedError,
    WebhookEvent,
)


class TestBackpressureAndShutdown(unittest.TestCase):
    def test_load_shedding_rejects_excess_burst_fast(self) -> None:
        async def scenario() -> tuple[int, int, int]:
            async with BoundedEventPipeline(
                max_queue_size=8,
                worker_count=2,
                max_concurrency=2,
                overflow_policy="shed",
                enqueue_timeout_s=0.0,
                downstream_latency_s=0.03,
            ) as pipe:
                for i in range(60):
                    await pipe.submit(WebhookEvent.make(i, payload_bytes=512))
            return pipe.stats.accepted, pipe.stats.processed, pipe.stats.rejected

        accepted, processed, rejected = asyncio.run(scenario())
        self.assertEqual(accepted, processed)
        self.assertGreater(rejected, 0)
        self.assertEqual(accepted + rejected, 60)

    def test_submit_or_raise_throws_pipeline_overloaded(self) -> None:
        async def scenario() -> bool:
            raised = False
            async with BoundedEventPipeline(
                max_queue_size=2,
                worker_count=1,
                max_concurrency=1,
                overflow_policy="shed",
                enqueue_timeout_s=0.0,
                downstream_latency_s=0.05,
            ) as pipe:
                for i in range(10):
                    try:
                        await pipe.submit_or_raise(WebhookEvent.make(i, payload_bytes=256))
                    except PipelineOverloadedError:
                        raised = True
                        break
            return raised

        self.assertTrue(asyncio.run(scenario()))

    def test_per_item_error_does_not_crash_taskgroup(self) -> None:
        errors: list[int] = []

        async def flaky_handler(event: WebhookEvent) -> None:
            await asyncio.sleep(0.002)
            if event.event_id % 5 == 0:
                raise ValueError(f"bad payload for event {event.event_id}")

        async def scenario() -> tuple[int, int]:
            async with BoundedEventPipeline(
                max_queue_size=16,
                worker_count=4,
                max_concurrency=4,
                handler=flaky_handler,
                on_item_error=lambda ev, _err: errors.append(ev.event_id),
            ) as pipe:
                for i in range(25):
                    await pipe.submit(WebhookEvent.make(i, payload_bytes=256))
            return pipe.stats.processed, pipe.stats.failed

        processed, failed = asyncio.run(scenario())
        self.assertEqual(failed, 5)
        self.assertEqual(processed, 20)
        self.assertEqual(sorted(errors), [0, 5, 10, 15, 20])


if __name__ == "__main__":
    unittest.main()
