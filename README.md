# Python `asyncio` Memory Leaks & Backpressure Lab

Companion repository for **"Debugging Silent Memory Leaks and Unbounded Task Queues in Python `asyncio` Services"**.

Every memory measurement, latency figure, and failure mode in the article is reproducible locally using **Python 3.12+** and the standard library (`asyncio`, `tracemalloc`, `gc`, `unittest`). Optional `psutil` and `pytest` support is included if installed, with stdlib fallbacks so the benchmarks run anywhere without extra dependencies.

## What This Repo Demonstrates

1. **Silent Task Disappearance (`scripts/demo_gc_pitfall.py`)**  
   Reproduces the CPython `asyncio.create_task()` weak-reference pitfall where unreferenced background tasks vanish mid-flight during garbage collection.
2. **Retained Task Leak vs. Unbounded `asyncio.Queue` vs. Bounded Backpressure (`scripts/run_benchmark.py`)**  
   Compares four realistic webhook ingestion architectures under a burst of 3,000 x 16 KiB events:
   - `naive_retained_tasks`: Fire-and-forget `create_task()` stored in a list without cleanup (leaks coroutine frames + payloads permanently and violates downstream concurrency caps).
   - `naive_unbounded_queue`: Fixed worker pool reading from `asyncio.Queue()` (`maxsize=0`), causing memory spikes and runaway p99 queueing latency under burst load.
   - `bounded_backpressure`: `asyncio.Queue(maxsize=128)` + `asyncio.TaskGroup` worker pool + `asyncio.Semaphore(32)` applying upstream backpressure.
   - `bounded_load_shedding`: Same bounded pipeline with fast-fail load shedding (`503` / `429` semantics) to cap tail latency under sustained overload.
3. **Production Leak Diagnosis (`scripts/diagnose_leak.py`)**  
   Uses `tracemalloc` snapshot diffs (`compare_to(..., "lineno")`) to pinpoint exact leaking allocation sites in a running event loop.

## Quick Start

```bash
# Requires Python 3.12+
python --version

# 1. Reproduce the unreferenced create_task() GC bug
python scripts/demo_gc_pitfall.py

# 2. Run tracemalloc leak diagnosis
python scripts/diagnose_leak.py

# 3. Run the 4-way memory, latency, and concurrency benchmark
python scripts/run_benchmark.py

# 4. Run automated verification suite (pytest or stdlib unittest)
pytest -v
# or without pytest:
PYTHONPATH=src python -m unittest discover -s tests -v
```

## Project Layout

```text
demo_repo/
├── pyproject.toml
├── README.md
├── scripts/
│   ├── demo_gc_pitfall.py      # Reproduces weak-ref task GC cancellation
│   ├── diagnose_leak.py        # tracemalloc snapshot diff diagnostic demo
│   └── run_benchmark.py        # Runs all 4 architectures & prints results table
├── src/async_backpressure/
│   ├── __init__.py
│   ├── models.py               # WebhookEvent, BenchmarkResult, ServiceStats
│   ├── profiling.py            # tracemalloc sampler, OS RSS reader, event-loop lag monitor
│   ├── naive_service.py        # Leaky retained-task & unbounded-queue services
│   └── bounded_service.py      # Production-safe TaskGroup + Semaphore + bounded Queue pipeline
└── tests/
    ├── test_gc_pitfall.py
    ├── test_naive_vs_bounded.py
    └── test_backpressure_shutdown.py
```
