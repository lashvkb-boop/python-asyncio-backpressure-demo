"""Demonstrate diagnosing asyncio memory leaks with tracemalloc snapshot diffs.

Captures isolated baseline snapshots before and after running 1,500 simulated
webhook events through:
1. NaiveRetainedTaskService (leaks completed Task results/frames permanently)
2. BoundedEventPipeline (drains cleanly to ~0 retained growth)

Prints the top allocation diffs by source line (`compare_to(..., "lineno")`),
mirroring how you isolate a silent leak in staging or production.

Run:
    python scripts/diagnose_leak.py
"""

from __future__ import annotations

import asyncio
import gc
import sys
import tracemalloc
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from async_backpressure import BoundedEventPipeline, NaiveRetainedTaskService, WebhookEvent


def print_top_diff(
    label: str,
    before: tracemalloc.Snapshot,
    after: tracemalloc.Snapshot,
    limit: int = 5,
) -> None:
    stats = after.compare_to(before, "lineno")
    total_diff_kb = sum(stat.size_diff for stat in stats) / 1024.0
    print(f"\n=== {label} (net diff: {total_diff_kb:+,.1f} KiB) ===")
    for idx, stat in enumerate(stats[:limit], start=1):
        frame = stat.traceback[0]
        short_file = Path(frame.filename).name
        print(
            f"  #{idx} {short_file}:{frame.lineno} | "
            f"{stat.size_diff / 1024.0:+8.1f} KiB "
            f"({stat.count_diff:+d} blocks, total {stat.size / 1024.0:,.1f} KiB)"
        )


async def diagnose_naive(event_count: int, payload_bytes: int) -> None:
    tracemalloc.start(10)
    await asyncio.sleep(0)
    gc.collect()
    before = tracemalloc.take_snapshot()

    naive = NaiveRetainedTaskService(downstream_latency_s=0.005)
    for i in range(event_count):
        await naive.submit(WebhookEvent.make(i, payload_bytes=payload_bytes))
    await naive.drain()
    await asyncio.sleep(0)
    gc.collect()

    after = tracemalloc.take_snapshot()
    print_top_diff("NaiveRetainedTaskService AFTER drain()", before, after)
    print(f"  Retained Task objects still pinned in memory: {naive.retained_task_count}")
    tracemalloc.stop()


async def diagnose_bounded(event_count: int, payload_bytes: int) -> None:
    tracemalloc.start(10)
    await asyncio.sleep(0)
    gc.collect()
    before = tracemalloc.take_snapshot()

    async with BoundedEventPipeline(
        max_queue_size=128,
        worker_count=32,
        max_concurrency=32,
        overflow_policy="block",
        downstream_latency_s=0.005,
        record_latencies=False,
    ) as pipe:
        for i in range(event_count):
            await pipe.submit(WebhookEvent.make(i, payload_bytes=payload_bytes))

    await asyncio.sleep(0)
    gc.collect()
    after = tracemalloc.take_snapshot()
    print_top_diff("BoundedEventPipeline AFTER context exit", before, after)
    print(f"  Processed events: {pipe.stats.processed}, Rejected: {pipe.stats.rejected}")
    tracemalloc.stop()


async def main() -> None:
    event_count = 1_500
    payload_bytes = 16_384
    await diagnose_naive(event_count, payload_bytes)
    gc.collect()
    await diagnose_bounded(event_count, payload_bytes)


if __name__ == "__main__":
    asyncio.run(main())
