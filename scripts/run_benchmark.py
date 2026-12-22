"""Reproducible 4-way asyncio benchmark comparing memory, concurrency, and latency.

Workload:
- 3,000 webhook events, each carrying a 16 KiB payload (~48 MiB raw volume)
- Burst arrival: batches of 100 events every 20 ms (~5,000 events/sec burst rate)
  (20 ms exceeds Windows' 15.625 ms event-loop clock resolution, ensuring
  consistent cross-platform timing on Windows, Linux, and macOS.)
- Simulated downstream I/O latency: 40 ms per event
- Target downstream concurrency budget: 32 workers / connections (~800 ev/s)

Scenarios:
1. naive_retained_tasks   : Unbounded create_task() stored in a list (no discard)
2. naive_unbounded_queue  : 32 workers + asyncio.Queue(maxsize=0)
3. bounded_backpressure   : 32 workers + Queue(maxsize=128) + TaskGroup + Semaphore(32)
4. bounded_load_shedding  : Same bounded pipeline + non-blocking put_nowait (429/503 shed)

Run:
    python scripts/run_benchmark.py
"""

from __future__ import annotations

import asyncio
import dataclasses
import gc
import json
import sys
import time
import tracemalloc
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from async_backpressure import (
    BenchmarkResult,
    BoundedEventPipeline,
    EventLoopLagMonitor,
    NaiveRetainedTaskService,
    NaiveUnboundedQueueService,
    WebhookEvent,
    get_process_rss_bytes,
)
from async_backpressure.profiling import percentile

TOTAL_EVENTS = 3_000
PAYLOAD_BYTES = 16_384
BATCH_SIZE = 100
BATCH_INTERVAL_S = 0.020  # > 15.625 ms Windows loop clock resolution
DOWNSTREAM_LATENCY_S = 0.040
WORKER_COUNT = 32
MAX_QUEUE_SIZE = 128
SHED_TIMEOUT_S = 0.0  # Immediate fast-fail put_nowait() for HTTP 429/503 load shedding


async def _emit_burst(submit_fn) -> float:
    """Emit TOTAL_EVENTS in realistic bursts and return producer wall duration."""
    t0 = time.perf_counter()
    for idx in range(TOTAL_EVENTS):
        await submit_fn(WebhookEvent.make(idx, payload_bytes=PAYLOAD_BYTES))
        if (idx + 1) % BATCH_SIZE == 0:
            await asyncio.sleep(BATCH_INTERVAL_S)
    return time.perf_counter() - t0


async def run_scenario(name: str) -> BenchmarkResult:
    await asyncio.sleep(0)
    gc.collect()
    baseline_rss = get_process_rss_bytes()
    tracemalloc.start()
    tracemalloc.reset_peak()
    baseline_current, _ = tracemalloc.get_traced_memory()

    monitor = EventLoopLagMonitor(interval_s=0.020)
    await monitor.start()
    start_t = time.perf_counter()

    # Keep service reference alive during post-drain measurement to capture
    # retained memory leaks honestly (especially for naive_retained_tasks).
    service_ref: object | None = None

    if name == "naive_retained_tasks":
        svc = NaiveRetainedTaskService(downstream_latency_s=DOWNSTREAM_LATENCY_S)
        service_ref = svc
        producer_s = await _emit_burst(svc.submit)
        await svc.drain()
        stats = svc.stats

    elif name == "naive_unbounded_queue":
        svc = NaiveUnboundedQueueService(
            worker_count=WORKER_COUNT,
            downstream_latency_s=DOWNSTREAM_LATENCY_S,
        )
        service_ref = svc
        await svc.start()
        producer_s = await _emit_burst(svc.submit)
        await svc.close()
        stats = svc.stats

    elif name == "bounded_backpressure":
        pipe = BoundedEventPipeline(
            max_queue_size=MAX_QUEUE_SIZE,
            worker_count=WORKER_COUNT,
            max_concurrency=WORKER_COUNT,
            overflow_policy="block",
            downstream_latency_s=DOWNSTREAM_LATENCY_S,
        )
        service_ref = pipe
        async with pipe:
            producer_s = await _emit_burst(pipe.submit)
        stats = pipe.stats

    elif name == "bounded_load_shedding":
        pipe = BoundedEventPipeline(
            max_queue_size=MAX_QUEUE_SIZE,
            worker_count=WORKER_COUNT,
            max_concurrency=WORKER_COUNT,
            overflow_policy="shed",
            enqueue_timeout_s=SHED_TIMEOUT_S,
            downstream_latency_s=DOWNSTREAM_LATENCY_S,
        )
        service_ref = pipe
        async with pipe:
            producer_s = await _emit_burst(pipe.submit)
        stats = pipe.stats

    else:
        raise ValueError(f"Unknown scenario: {name}")

    total_elapsed_s = time.perf_counter() - start_t
    await monitor.stop()

    await asyncio.sleep(0)
    gc.collect()
    current_after, peak_bytes = tracemalloc.get_traced_memory()
    tracemalloc.stop()

    peak_mb = max(0.0, (peak_bytes - baseline_current) / (1024 * 1024))
    retained_mb = max(0.0, (current_after - baseline_current) / (1024 * 1024))
    peak_rss_delta_mb = max(
        0.0, (monitor.peak_rss_bytes - baseline_rss) / (1024 * 1024)
    )

    result = BenchmarkResult(
        name=name,
        total_submitted=TOTAL_EVENTS,
        accepted=stats.accepted,
        processed=stats.processed,
        rejected=stats.rejected,
        failed=stats.failed,
        producer_elapsed_s=round(producer_s, 3),
        total_elapsed_s=round(total_elapsed_s, 3),
        throughput_eps=round(stats.processed / total_elapsed_s, 1)
        if total_elapsed_s > 0
        else 0.0,
        peak_tracemalloc_mb=round(peak_mb, 2),
        retained_tracemalloc_mb=round(retained_mb, 2),
        peak_rss_delta_mb=round(peak_rss_delta_mb, 2),
        peak_tasks=monitor.peak_tasks,
        max_in_flight=stats.max_in_flight,
        max_queue_depth=stats.max_queue_depth,
        p50_latency_ms=round(percentile(stats.latencies_ms, 50), 1),
        p95_latency_ms=round(percentile(stats.latencies_ms, 95), 1),
        p99_latency_ms=round(percentile(stats.latencies_ms, 99), 1),
        max_loop_lag_ms=round(monitor.max_lag_ms, 1),
    )

    del service_ref
    gc.collect()
    return result


def format_markdown_table(results: list[BenchmarkResult]) -> str:
    headers = [
        "Scenario",
        "Processed / Shed",
        "Peak tracemalloc (MiB)",
        "Retained After Drain (MiB)",
        "Peak RSS Delta (MiB)",
        "Peak Tasks",
        "Max In-Flight",
        "Max Queue",
        "p50 / p95 / p99 Latency (ms)",
        "Producer / Total (s)",
        "Throughput (ev/s)",
    ]
    lines = [
        "| " + " | ".join(headers) + " |",
        "| " + " | ".join(["---"] * len(headers)) + " |",
    ]
    for r in results:
        row = [
            f"`{r.name}`",
            f"{r.processed:,} / {r.rejected:,}",
            f"{r.peak_tracemalloc_mb:.2f}",
            f"{r.retained_tracemalloc_mb:.2f}",
            f"{r.peak_rss_delta_mb:.2f}",
            f"{r.peak_tasks:,}",
            f"{r.max_in_flight:,}",
            f"{r.max_queue_depth:,}",
            f"{r.p50_latency_ms:.1f} / {r.p95_latency_ms:.1f} / {r.p99_latency_ms:.1f}",
            f"{r.producer_elapsed_s:.2f} / {r.total_elapsed_s:.2f}",
            f"{r.throughput_eps:,.1f}",
        ]
        lines.append("| " + " | ".join(row) + " |")
    return "\n".join(lines)


async def main() -> None:
    scenarios = [
        "naive_retained_tasks",
        "naive_unbounded_queue",
        "bounded_backpressure",
        "bounded_load_shedding",
    ]
    results: list[BenchmarkResult] = []
    for scenario in scenarios:
        res = await run_scenario(scenario)
        results.append(res)

    print("\n=== Python asyncio Backpressure Benchmark Results ===\n")
    print(format_markdown_table(results))
    print("\n=== Raw JSON ===")
    print(json.dumps([dataclasses.asdict(r) for r in results], indent=2))


if __name__ == "__main__":
    asyncio.run(main())
