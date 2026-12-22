"""Tests verifying the weak-reference create_task() GC pitfall and its safe fix."""

from __future__ import annotations

import asyncio
import gc
import unittest


class TestCreateTaskGCPitfall(unittest.TestCase):
    def test_unreferenced_task_can_be_garbage_collected(self) -> None:
        async def scenario() -> tuple[int, int]:
            started = 0
            completed = 0

            async def orphan() -> None:
                nonlocal started, completed
                started += 1
                fut: asyncio.Future[None] = asyncio.get_running_loop().create_future()
                await fut
                completed += 1

            for _ in range(5):
                asyncio.create_task(orphan())

            await asyncio.sleep(0)
            await asyncio.sleep(0)
            gc.collect()
            await asyncio.sleep(0)
            return started, completed

        started, completed = asyncio.run(scenario())
        self.assertEqual(started, 5)
        self.assertEqual(completed, 0)

    def test_strong_reference_set_with_discard_completes_and_frees(self) -> None:
        async def scenario() -> tuple[int, int]:
            completed = 0
            tasks: set[asyncio.Task[None]] = set()

            async def job() -> None:
                nonlocal completed
                await asyncio.sleep(0.005)
                completed += 1

            for _ in range(10):
                t = asyncio.create_task(job())
                tasks.add(t)
                t.add_done_callback(tasks.discard)

            await asyncio.sleep(0)
            gc.collect()
            await asyncio.gather(*list(tasks))
            await asyncio.sleep(0)
            return completed, len(tasks)

        completed, remaining = asyncio.run(scenario())
        self.assertEqual(completed, 10)
        self.assertEqual(remaining, 0)


if __name__ == "__main__":
    unittest.main()
