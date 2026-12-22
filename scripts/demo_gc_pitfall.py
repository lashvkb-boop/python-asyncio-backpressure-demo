"""Reproduce the CPython asyncio.create_task() weak-reference GC pitfall.

Per Python's official asyncio documentation, the event loop keeps only weak
references to tasks scheduled via ``asyncio.create_task()``. If user code does
not hold a strong reference to the returned Task object, the garbage collector
can destroy the task mid-execution — silently dropping work before ``finally``
blocks run or completing halfway through a multi-step async workflow.

Run:
    python scripts/demo_gc_pitfall.py
"""

from __future__ import annotations

import asyncio
import gc
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))


async def run_weak_ref_repro(num_tasks: int = 20) -> tuple[int, int]:
    """Schedule fire-and-forget tasks without strong refs and trigger GC."""
    started = 0
    completed = 0

    async def fragile_job(job_id: int) -> None:
        nonlocal started, completed
        started += 1
        # Suspend on a local Future that has no external strong reference;
        # once GC runs, the unreferenced Task awaiting it is collected immediately.
        fut: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        try:
            await fut
            completed += 1
        finally:
            # Never runs if the Task object is garbage-collected while suspended
            # (instead CPython prints "Task was destroyed but it is pending!").
            _ = job_id

    for i in range(num_tasks):
        # BUG: Return value of asyncio.create_task() is discarded!
        asyncio.create_task(fragile_job(i))

    # Give every task one event-loop turn to start and suspend on its Future.
    await asyncio.sleep(0)
    await asyncio.sleep(0)

    # Trigger garbage collection — unreferenced pending tasks vanish.
    gc.collect()
    await asyncio.sleep(0)
    return started, completed


async def run_strong_ref_safe(num_tasks: int = 20) -> tuple[int, int, int]:
    """Hold strong references in a set and discard automatically on completion."""
    started = 0
    completed = 0
    background_tasks: set[asyncio.Task[None]] = set()

    async def safe_job(job_id: int) -> None:
        nonlocal started, completed
        started += 1
        await asyncio.sleep(0.01)
        completed += 1
        _ = job_id

    for i in range(num_tasks):
        task = asyncio.create_task(safe_job(i))
        background_tasks.add(task)
        task.add_done_callback(background_tasks.discard)

    await asyncio.sleep(0)
    gc.collect()
    await asyncio.gather(*list(background_tasks))
    await asyncio.sleep(0)  # Let done callbacks fire
    return started, completed, len(background_tasks)


async def main() -> None:
    print("=== 1. Unreferenced create_task() under GC ===")
    started, completed = await run_weak_ref_repro(10)
    print(f"Started: {started}, Completed: {completed} (dropped: {started - completed})")

    print("\n=== 2. Safe strong-ref set + add_done_callback(discard) ===")
    s2, c2, remaining = await run_strong_ref_safe(10)
    print(f"Started: {s2}, Completed: {c2}, Remaining refs after drain: {remaining}")


if __name__ == "__main__":
    asyncio.run(main())
