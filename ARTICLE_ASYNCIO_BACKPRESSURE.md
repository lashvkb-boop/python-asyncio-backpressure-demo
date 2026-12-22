# Debugging Silent Memory Leaks and Unbounded Task Queues in Python `asyncio` Services

Every backend team running Python `asyncio` in production eventually hits the same 3 a.m. page. A webhook processor, notification worker, or telemetry ingestion API sits quietly at 180 MiB of RAM for days. Then an upstream partner replays a backlog or a traffic spike hits, memory climbs in a smooth straight line to the container limit, and Kubernetes sends `SIGKILL` (`OOMKilled`).

When you pull the logs the next morning, nothing looks broken. No unhandled tracebacks. No `MemoryError`. Every unit test passes. Even worse, when you replay 200 sample requests locally in staging, memory climbs slightly and returns to baseline the moment the burst finishes.

That is what makes `asyncio` memory bugs so painful: they rarely come from classic Python reference cycles. They come from **task lifecycle bugs** and **missing backpressure**. In synchronous threaded servers, the OS thread pool and socket listen backlog cap concurrency automatically, even if the failure mode is crude. Under `asyncio`, spawning a coroutine costs a couple of kilobytes and takes microseconds, which makes it easy to buffer tens of thousands of in-flight payloads inside Python's heap without noticing you built an unbounded queue.

This walkthrough reproduces three real `asyncio` failure modes on Python 3.12.10, pinpoints the leaking lines with `tracemalloc` and OS RSS profiling, and replaces them with a bounded pipeline built on `asyncio.Queue(maxsize=...)`, `asyncio.TaskGroup`, and `asyncio.Semaphore`. All code and benchmark numbers below come directly from [the companion repository (`python-asyncio-backpressure-demo`)](https://github.com/lashvkb-boop/python-asyncio-backpressure-demo) and run locally using Python 3.12's standard library.

## Prerequisites and Test Environment

Every benchmark and test command in this guide runs locally with zero required third-party services:

- **Python 3.12.10** (uses `asyncio.TaskGroup`, added in Python 3.11)
- Standard library only (`asyncio`, `tracemalloc`, `gc`, `unittest`)
- Optional `psutil>=5.9.0` (for OS RSS delta measurements) and `pytest>=8.0.0` (standard-library fallbacks run if omitted)

---

## The Two-Sided `asyncio.create_task()` Trap

Most async leaks start with a seemingly innocent requirement: an HTTP endpoint receives a webhook, acknowledges `202 Accepted`, and kicks off background work so the caller doesn't wait on a slow downstream database or third-party API.

```python
# Looks harmless. Breaks in two different ways.
async def handle_webhook(event: WebhookEvent) -> None:
    asyncio.create_task(dispatch_downstream(event))
```

Depending on how your team writes this pattern, you hit one of two opposite bugs.

### Trap 1: Unreferenced Tasks Vanish Mid-Flight

Python's official `asyncio` documentation includes an easy-to-miss warning: **the event loop holds only a weak reference to tasks created with `asyncio.create_task()`**. If user code discards the returned `Task` object and the task suspends on an awaitable that isn't pinned elsewhere, CPython's garbage collector can destroy the task before it finishes. Your `finally` cleanup block never runs, and the work disappears silently.

Reproduce this in ~20 lines of Python (`scripts/demo_gc_pitfall.py` in the companion repo):

```python
import asyncio
import gc


async def run_weak_ref_repro(num_tasks: int = 10) -> tuple[int, int]:
    started = 0
    completed = 0

    async def fragile_job(job_id: int) -> None:
        nonlocal started, completed
        started += 1
        fut: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        try:
            await fut
            completed += 1
        finally:
            # Never runs if GC collects the pending Task object
            _ = job_id

    for i in range(num_tasks):
        # BUG: Return value discarded; loop only keeps a weak reference
        asyncio.create_task(fragile_job(i))

    await asyncio.sleep(0)
    await asyncio.sleep(0)
    gc.collect()
    await asyncio.sleep(0)
    return started, completed
```

Running this on Python 3.12.10 immediately prints CPython's diagnostic warning to `stderr` and drops every single task:

```text
Task was destroyed but it is pending!
task: <Task pending name='Task-2' coro=<run_weak_ref_repro.<locals>.fragile_job() done, defined at ...\scripts\demo_gc_pitfall.py:28> wait_for=<Future pending cb=[Task.task_wakeup()]>>
...
=== 1. Unreferenced create_task() under GC ===
Started: 10, Completed: 0 (dropped: 10)
```

The standard documented fix is to keep strong references in a `set` and discard each task automatically via `add_done_callback`:

```python
background_tasks: set[asyncio.Task[None]] = set()

task = asyncio.create_task(safe_job(i))
background_tasks.add(task)
task.add_done_callback(background_tasks.discard)
```

With that callback attached, all 10 tasks survive garbage collection, complete cleanly, and leave `len(background_tasks) == 0`.

### Trap 2: The Overcorrection That Leaks Permanently

In real codebases, engineers often catch the weak-reference warning during code review and "fix" it by appending tasks to a list on a long-lived service object, or storing them in a `set` without attaching a `done_callback`:

```python
class NaiveRetainedTaskService:
    def __init__(self, downstream_latency_s: float = 0.040) -> None:
        self._downstream_latency_s = downstream_latency_s
        self._tasks: list[asyncio.Task[bytes]] = []
        self._in_flight = 0

    async def submit(self, event: WebhookEvent) -> None:
        # BUG 1: No concurrency limit or upstream backpressure.
        # BUG 2: Finished Tasks stay in self._tasks forever.
        task = asyncio.create_task(self._process(event))
        self._tasks.append(task)

    async def _process(self, event: WebhookEvent) -> bytes:
        self._in_flight += 1
        try:
            await asyncio.sleep(self._downstream_latency_s)
            # Returning a response body/payload pins it inside Task._result
            return event.payload
        finally:
            self._in_flight -= 1
```

Look closely at what stays pinned in RAM after `_process()` finishes:

1. **The `asyncio.Task` object itself** remains strongly referenced by `self._tasks`.
2. **Its return value (`Task._result`) or unhandled exception (`Task._exception` plus the full `__traceback__` chain)** stays alive as long as the `Task` object lives. If the coroutine returns a parsed JSON response or fails with an exception whose frame references the 16 KiB `event.payload`, that entire object graph is pinned forever.
3. **Unconstrained fan-out crushes downstream dependencies.** Even if you *did* add `task.add_done_callback(self._tasks.discard)`, calling `create_task()` on every incoming request gives you zero concurrency control. When 5,000 webhooks arrive in one second against a 40 ms downstream call, you immediately spawn hundreds of concurrent tasks, exhausting your PostgreSQL connection pool or triggering upstream `429 Too Many Requests` errors.

---

## The Unbounded `asyncio.Queue()` Illusion

Once a team realizes fire-and-forget `create_task()` blows past database connection limits, the next refactor almost always introduces a fixed pool of worker tasks reading from an `asyncio.Queue`:

```python
class NaiveUnboundedQueueService:
    def __init__(self, *, worker_count: int = 32, downstream_latency_s: float = 0.040) -> None:
        self._worker_count = worker_count
        self._downstream_latency_s = downstream_latency_s
        # BUG: maxsize defaults to 0, which means INFINITE capacity.
        self._queue: asyncio.Queue[WebhookEvent | None] = asyncio.Queue()
        self._workers: list[asyncio.Task[None]] = []

    async def submit(self, event: WebhookEvent) -> None:
        # Never blocks, never pushes back on fast producers.
        self._queue.put_nowait(event)
```

At first glance, this looks solid. Active task count is strictly capped at 32 workers. Downstream concurrency never exceeds 32 connections. When you run a test suite and shut the service down, the queue drains and memory returns to baseline.

Under sustained burst traffic, this pattern breaks down for a reason predicted directly by **Little's Law**:

$$L = \lambda \cdot W$$

Here, $L$ is the average number of items in the system, $\lambda$ is the arrival rate, and $W$ is the average time each item spends waiting and executing.

With 32 workers and a 40 ms downstream call, your maximum steady-state drain rate is roughly:

$$\frac{32\text{ workers}}{0.040\text{ s}} = 800\text{ events/sec}$$

If an upstream webhook spike delivers 5,000 events/sec, your service accumulates roughly **4,200 events every second** inside `self._queue._queue` (a Python `collections.deque`). At 16 KiB per webhook payload, that is **~65 MiB of RAM added per second** of burst. Even if the burst stops after one second and the pod survives, the last event in that burst now sits behind more than 2,000 queued items. A 40 ms operation turns into a **2+ second p99 latency spike**. Upstream callers time out and retry, which feeds the queue even faster.

Worse still, during a rolling deploy (`SIGTERM`), draining an unbounded queue takes longer than Kubernetes' `terminationGracePeriodSeconds` (30 seconds by default), so your pod gets killed mid-drain and loses every buffered event.

---

## Pinpointing the Leak with `tracemalloc` (and OS RSS)

Before changing architecture, you need proof of *where* memory is accumulating. Python's built-in `tracemalloc` module tracks exact file names and line numbers for Python heap allocations with zero third-party installs.

The mistake many developers make with `tracemalloc` is looking at a single snapshot in isolation, which is noisy with module imports and framework internals. Instead, take **two snapshots across a steady-state workload window** (after forcing garbage collection and yielding once to the event loop), then diff them with `compare_to(baseline, "lineno")`:

```python
import asyncio
import gc
import tracemalloc
from pathlib import Path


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
```

Running `python scripts/diagnose_leak.py` across 1,500 simulated 16 KiB webhook events exposes the leak immediately:

```text
=== NaiveRetainedTaskService AFTER drain() (net diff: +25,099.3 KiB) ===
  #1 models.py:23 | +24048.3 KiB (+1500 blocks, total 24,048.3 KiB)
  #2 base_events.py:457 |   +409.0 KiB (+4245 blocks, total 409.0 KiB)
  #3 naive_service.py:60 |   +316.4 KiB (+1500 blocks, total 316.4 KiB)
  #4 _weakrefset.py:88 |   +245.2 KiB (+1501 blocks, total 245.3 KiB)
  #5 naive_service.py:78 |    +35.2 KiB (+1500 blocks, total 35.2 KiB)
  Retained Task objects still pinned in memory: 1500

=== BoundedEventPipeline AFTER context exit (net diff: +8.8 KiB) ===
  #1 taskgroups.py:194 |     +2.0 KiB (+1 blocks, total 2.0 KiB)
  #2 queues.py:54 |     +1.0 KiB (+2 blocks, total 1.0 KiB)
  #3 queues.py:48 |     +0.7 KiB (+2 blocks, total 0.7 KiB)
  #4 queues.py:39 |     +0.7 KiB (+2 blocks, total 0.7 KiB)
  #5 queues.py:37 |     +0.7 KiB (+2 blocks, total 0.7 KiB)
  Processed events: 1500, Rejected: 0
```

Look at how readable that diff is:

- **`models.py:23` (`+24,048.3 KiB`, `+1500 blocks`)** points straight to `WebhookEvent.make()`, proving all 1,500 payload buffers survived `drain()`.
- **`naive_service.py:60` (`+316.4 KiB`, `+1500 blocks`)** points straight to `asyncio.create_task(self._process(event))`.
- **`_weakrefset.py:88` (`+245.2 KiB`, `+1501 blocks`)** shows CPython's internal `WeakSet` tracking 1,500 live `Task` objects that still have strong references elsewhere.
- By contrast, after processing the exact same 1,500 events, `BoundedEventPipeline` retains **+8.8 KiB** for the idle pipeline wrapper objects, with zero payloads and zero leaked tasks.

### Why You Must Also Measure OS RSS and Event-Loop Lag

`tracemalloc` only intercepts allocations made through Python's memory allocators (`PyMem_*` / `PyObject_*`). In production, two blind spots remain if you only watch `tracemalloc`:

1. **OS RSS stays elevated after large spikes.** CPython's `pymalloc` allocator organizes small objects into 256 KiB arenas (and glibc's `malloc` holds freed heap pages unless fragmentation clears). Even when `naive_unbounded_queue` drains back to `0.11 MiB` in `tracemalloc`, the peak OS RSS spike (`+34.25 MiB` in our benchmark) still counts against your container's cgroup memory limit and can trigger an OOM kill *during* the spike or leave high-water RSS fragmented afterward.
2. **Event-loop lag reveals hidden scheduler saturation.** Adding a lightweight periodic ticker (`EventLoopLagMonitor`) that sleeps for `interval_s` and measures `max(0.0, (loop.time() - expected) * 1000.0)` catches CPU-bound payload serialization or giant ready-queue stalls before users complain about timeouts.

---

## Building a Production-Safe Bounded Pipeline in Python 3.12

To eliminate both silent task leaks and unbounded buffering simultaneously, a production `asyncio` worker service needs four guarantees:

1. **A hard memory ceiling** via a bounded `asyncio.Queue(maxsize=N)`.
2. **Structured worker lifecycles** via Python 3.11+'s `asyncio.TaskGroup` so workers cannot become orphaned zombies and fatal crashes cancel siblings cleanly.
3. **Explicit downstream concurrency control** via `asyncio.Semaphore(max_concurrency)` so external pools (Postgres, Redis, upstream APIs) are protected even if you scale worker topologies or fan out sub-calls.
4. **An intentional overflow policy:** either **blocking backpressure** (`await queue.put(event)`) or **fast-fail load shedding** (`put_nowait()` / `wait_for(..., timeout=...)` translating to HTTP `429`/`503`).

Here is the lifecycle setup in `src/async_backpressure/bounded_service.py`:

```python
from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable
from typing import Literal

from .models import ServiceStats, WebhookEvent

EventHandler = Callable[[WebhookEvent], Awaitable[None]]
OverflowPolicy = Literal["block", "shed"]


class PipelineOverloadedError(RuntimeError):
    """Raised when load-shedding rejects an event because the queue is full."""


class BoundedEventPipeline:
    def __init__(
        self,
        *,
        max_queue_size: int = 128,
        worker_count: int = 32,
        max_concurrency: int = 32,
        overflow_policy: OverflowPolicy = "block",
        enqueue_timeout_s: float = 0.02,
        handler: EventHandler | None = None,
        downstream_latency_s: float = 0.040,
        on_item_error: Callable[[WebhookEvent, Exception], None] | None = None,
    ) -> None:
        self._max_queue_size = max_queue_size
        self._worker_count = worker_count
        self._overflow_policy: OverflowPolicy = overflow_policy
        self._enqueue_timeout_s = enqueue_timeout_s
        self._handler = handler
        self._downstream_latency_s = downstream_latency_s
        self._on_item_error = on_item_error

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
            for _ in range(self._worker_count):
                await self._queue.put(None)
            await self._queue.join()
        return await self._task_group.__aexit__(exc_type, exc, tb)
```

Notice how `__aexit__` pushes one `None` sentinel per worker and awaits `self._queue.join()` before closing the `TaskGroup`. That drains accepted items cleanly on normal shutdown while letting exceptions propagate straight into `TaskGroup.__aexit__` for immediate cancellation.

Next, `submit()` enforces either blocking backpressure or bounded load shedding at ingress:

```python
    async def submit(self, event: WebhookEvent) -> bool:
        if self._closing:
            raise RuntimeError("Cannot submit events after shutdown has started")

        if self._overflow_policy == "block":
            await self._queue.put(event)
        else:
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
```

### Three Subtle Details Inside `_worker()` That Matter in Production

Writing the worker loop cleanly is where most `TaskGroup` bugs hide. Look closely at `_worker()`:

```python
    async def _worker(self, worker_id: int) -> None:
        while True:
            event = await self._queue.get()
            if event is None:
                self._queue.task_done()
                return

            try:
                async with self._semaphore:
                    self._in_flight += 1
                    try:
                        if self._handler is not None:
                            await self._handler(event)
                        else:
                            await asyncio.sleep(self._downstream_latency_s)
                        self.stats.processed += 1
                        self.stats.latencies_ms.append(
                            (time.perf_counter() - event.enqueued_at) * 1000.0
                        )
                    except asyncio.CancelledError:
                        # Critical: NEVER swallow CancelledError in a TaskGroup.
                        raise
                    except Exception as err:
                        # Isolate poison-pill payloads so one bad webhook does
                        # not cancel all sibling workers in the TaskGroup.
                        self.stats.failed += 1
                        if self._on_item_error is not None:
                            self._on_item_error(event, err)
                    finally:
                        self._in_flight -= 1
            finally:
                self._queue.task_done()
```

Three design decisions here prevent subtle outages:

1. **Isolate per-item exceptions inside the worker.** By design, if *any* task inside an `asyncio.TaskGroup` raises an unhandled exception, the `TaskGroup` immediately cancels **every sibling worker** and raises an `ExceptionGroup`. That is ideal for fatal configuration errors, but disastrous if a single malformed JSON webhook kills all 32 workers. Catching `Exception` per item (routing it to dead-letter storage or error monitoring via `on_item_error`) isolates poison pills while preserving `TaskGroup` cancellation for fatal failures.
2. **Always re-raise `asyncio.CancelledError`.** Because `CancelledError` inherits from `BaseException` (not `Exception`) in Python 3.8+, `except Exception:` already skips it. Writing `except asyncio.CancelledError: raise` explicitly protects you against overly broad `except BaseException:` blocks during future refactors.
3. **Call `self._queue.task_done()` in an outer `finally` block.** If a worker raises or gets cancelled after `queue.get()` returns an item, forgetting `task_done()` causes `await self._queue.join()` during shutdown to hang forever. Putting `task_done()` in the outer `finally` guarantees clean termination on both happy and error paths.

---

## Real Measured Benchmarks (Python 3.12.10)

To compare all four architectures under identical burst pressure, `scripts/run_benchmark.py` runs the same workload against each implementation in sequence (with forced `gc.collect()`, isolated `tracemalloc` peaks, OS RSS tracking via `psutil`, and an active `EventLoopLagMonitor`):

- **Workload:** 3,000 webhook events, each carrying a unique 16 KiB payload (~46.9 MiB raw payload bytes) so CPython cannot deduplicate or intern buffers.
- **Burst Profile:** 100 events emitted every 20 ms (~5,000 events/sec burst rate). *(Side note: we deliberately use 20 ms rather than 10 ms because Windows' `ProactorEventLoop` has a 15.625 ms `_clock_resolution`; sleeps shorter than the loop quantum can fire immediately when the ready queue is non-empty, skewing cross-platform timing.)*
- **Downstream I/O:** 40 ms simulated async I/O per event, with a 32-connection concurrency budget (~800–1,000 ev/s steady-state capacity).
- **Bounded Configuration:** `max_queue_size=128`, `worker_count=32`, `max_concurrency=32`.

Here are the exact numbers measured on Python 3.12.10 (`python scripts/run_benchmark.py`):

| Scenario | Processed / Shed | Peak `tracemalloc` (MiB) | Retained After Drain (MiB) | Peak RSS Delta (MiB) | Peak Tasks | Max In-Flight | Max Queue | p50 / p95 / p99 Latency (ms) | Producer / Total (s) | Throughput (ev/s) |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `naive_retained_tasks` | 3,000 / 0 | **49.28** | **48.88** | **52.36** | 202 | **200** | 3,000 | 34.3 / 39.3 / 61.8 | 0.94 / 0.97 | 3,090.9 |
| `naive_unbounded_queue` | 3,000 / 0 | **33.91** | 0.11 | **34.25** | 34 | 32 | **2,104** | 1,088.3 / 2,028.9 / **2,092.9** | 0.93 / 3.02 | 993.4 |
| `bounded_backpressure` | 3,000 / 0 | **2.73** | **0.10** | **3.38** | 34 | **32** | **128** | 154.6 / 218.6 / **249.5** | 3.11 / 3.23 | 928.4 |
| `bounded_load_shedding` | 859 / 2,141 | **2.66** | **0.04** | **2.68** | 34 | **32** | **128** | 153.9 / 218.2 / **252.8** | **0.90** / 1.03 | 834.5 |

### Reading the Results Like an SRE

Every row highlights a distinct production trade-off:

1. **Why `naive_retained_tasks` looks dangerously good in naive load tests:** It reports the highest throughput (`3,090.9 ev/s`) and lowest latency (`61.8 ms` p99), *only* because it cheats by launching **200 simultaneous downstream calls**, over 6x higher than our 32-connection budget. Against a real database, those 200 concurrent queries pile onto connection-pool locks and collapse throughput. Worse, it spikes heap usage to **49.28 MiB** (`52.36 MiB` RSS delta) and **permanently leaks 48.88 MiB** after `drain()` finishes. Run ten bursts like this and your 512 MiB container is dead.
2. **Why `naive_unbounded_queue` slips past staging:** Retained memory after drain drops to `0.11 MiB` (nearly zero; almost all of it is the benchmark's own 3,000-float latency array), so a simple post-test memory check passes. Yet *during* the burst, the queue balloons to **2,104 buffered items**, spiking `tracemalloc` to **33.91 MiB** (`34.25 MiB` RSS) and driving **p99 latency to 2,092.9 ms**, more than 50x the 40 ms downstream operation.
3. **Why `bounded_backpressure` is the right default for internal consumers:** Capping the queue at 128 items slashes peak Python heap by **18.1x** compared to retained tasks (`49.28 → 2.73 MiB`) and **12.4x** compared to an unbounded queue (`33.91 → 2.73 MiB`), while cutting OS RSS delta by **10.1x** (`34.25 → 3.38 MiB`). Better yet, p99 latency drops **8.4x** (`2,092.9 → 249.5 ms`), **zero events are dropped**, and steady-state throughput remains at `928.4 ev/s` (~93.5% of the unbounded queue). Look at the `Producer / Total` column (`3.11 / 3.23 s`): backpressure smoothly paces the producer across 3.11 seconds instead of letting it dump 2,104 events into RAM in 0.93 seconds.
4. **When to switch to `bounded_load_shedding`:** Blocking backpressure works great when your producer is a Kafka consumer, SQS poller, or TCP stream that *can* pause safely. It does **not** work when your producer is an edge HTTP server (FastAPI/Starlette/Uvicorn) facing impatient webhook senders. Stalling 500 HTTP connections for 3+ seconds ties up file descriptors and triggers cascading retries. Switching `overflow_policy="shed"` (using non-blocking `put_nowait()`, or a short timeout like `enqueue_timeout_s=0.02`) keeps the producer fast (`0.90 s`), caps memory at **2.66 MiB**, holds accepted p99 latency at **252.8 ms**, and explicitly rejects overflow traffic (`2,141` events) so your HTTP handler can return `503 Service Unavailable` with a `Retry-After` header.

---

## Choosing Queue Size and Production Alerting Signals

How big should `max_queue_size` be? A practical rule of thumb is **2x to 4x your `max_concurrency`**. That gives you enough headroom to absorb micro-bursts and keep workers fed without starvation, while keeping worst-case memory (`(max_queue_size + max_concurrency) × max_payload_bytes`) comfortably inside 10–15% of your container memory limit and worst-case queueing delay inside your SLA.

In our benchmark (`max_concurrency=32`, `max_queue_size=128`, 16 KiB payload):

- **Worst-case buffered memory:** `(128 + 32) × 16 KiB ≈ 2.5 MiB` (matching our measured `2.73 MiB` peak `tracemalloc` almost to the decimal!).
- **Worst-case queue wait time:** `128 / 800 ev/s = 160 ms`, plus `40 ms` execution ≈ `200–250 ms` p99 (again matching our measured `249.5 ms`!).

Once deployed, instrument five metrics so you never debug an `asyncio` leak blind again:

1. **Queue saturation ratio (`queue.qsize() / queue.maxsize`):** Alert if it stays above `0.80` for more than a minute. That warns you downstream I/O is falling behind before any memory limit is threatened.
2. **Active task gauge (`len(asyncio.all_tasks())`):** In a healthy bounded service, this stays nearly flat (`worker_count + a handful of runtime tasks`, e.g., `34` in our benchmark). A slow upward sawtooth means someone added a raw `create_task()` call without bounds.
3. **Load-shedding rejection rate (`pipeline.rejected_total`):** Differentiates intentional `429`/`503` protection from silent drops.
4. **Event-loop scheduling lag (p95 / p99 ms):** Catches synchronous blocking calls (like un-offloaded JSON parsing, regex backtracking, or blocking DB drivers) starving your async workers.
5. **Process RSS vs. Python heap (`tracemalloc` in staging / canary pods):** Never leave `tracemalloc` enabled permanently across all production pods (it adds CPU and memory overhead), but wire an authenticated admin endpoint or signal handler to toggle short 60-second `tracemalloc` snapshots on a single canary instance whenever RSS diverges from normal baselines.

---

## Limitations and When Not to Use an In-Process Queue

An in-memory `BoundedEventPipeline` solves heap blowups and single-process fan-out, but it is the wrong primitive in three common production cases:

1. **You need durability across crashes or deploys.** Any payload buffered inside `asyncio.Queue` vanishes if Kubernetes sends `SIGKILL` or a node reboots mid-drain. If losing a billing webhook or audit event violates your SLA, persist events to Redis Streams, Amazon SQS, RabbitMQ, or a PostgreSQL `SELECT ... FOR UPDATE SKIP LOCKED` table *before* returning `202 Accepted`.
2. **Your workload is CPU-bound.** `asyncio.Semaphore` and `TaskGroup` only bound I/O concurrency. Heavy cryptography, PDF rendering, or giant JSON schema validation blocks the single event-loop thread and spikes `EventLoopLagMonitor`. Offload CPU work to a bounded `ProcessPoolExecutor` or a dedicated worker pool instead.
3. **You need a global downstream rate limit across many replicas.** A semaphore of `32` caps one Python worker process. Multiply that across 8 pods running 4 Uvicorn workers each, and your fleet still opens 1,024 simultaneous downstream connections. Divide `max_concurrency` per worker or enforce a shared pool limit through PgBouncer or a Redis token bucket.

---

## Summary and Reproducible Code

Silent memory leaks in Python `asyncio` services rarely require esoteric garbage-collector tuning. Almost every production OOM traces back to one of three concrete patterns:

- Discarding `asyncio.create_task()` references (causing silent GC drops) or over-correcting into an unpruned task list (causing permanent leaks and uncontrolled fan-out).
- Leaving `asyncio.Queue()` at its default `maxsize=0`, turning downstream slowdowns into infinite RAM buffers and multi-second p99 latency spikes.
- Missing explicit backpressure or load-shedding boundaries at the edge of your service.

Bounding `asyncio.Queue`, running workers inside Python 3.12's `asyncio.TaskGroup`, capping downstream calls with `asyncio.Semaphore`, isolating per-item exceptions, and checking `tracemalloc` diffs in CI turns erratic heap spikes into a fixed memory budget.

You can clone the full runnable benchmark, `tracemalloc` leak diagnostic script, and automated `pytest`/`unittest` suite (including regression tests asserting strict memory and queue bounds) from [github.com/lashvkb-boop/python-asyncio-backpressure-demo](https://github.com/lashvkb-boop/python-asyncio-backpressure-demo).
