"""Lightweight profiling helpers: OS RSS, event-loop lag, and percentile math."""

from __future__ import annotations

import asyncio
import ctypes
import math
import os
import sys
import time
from typing import Sequence


def get_process_rss_bytes() -> int:
    """Return current process Resident Set Size (RSS) in bytes.

    Uses psutil when available, with zero-dependency OS fallbacks for Windows
    (K32GetProcessMemoryInfo) and POSIX (/proc/self/statm or resource).
    """
    try:
        import psutil  # type: ignore[import-not-found]

        return int(psutil.Process(os.getpid()).memory_info().rss)
    except Exception:
        pass

    if sys.platform == "win32":
        class PROCESS_MEMORY_COUNTERS(ctypes.Structure):
            _fields_ = [
                ("cb", ctypes.c_ulong),
                ("PageFaultCount", ctypes.c_ulong),
                ("PeakWorkingSetSize", ctypes.c_size_t),
                ("WorkingSetSize", ctypes.c_size_t),
                ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
                ("QuotaPagedPoolUsage", ctypes.c_size_t),
                ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
                ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
                ("PagefileUsage", ctypes.c_size_t),
                ("PeakPagefileUsage", ctypes.c_size_t),
            ]

        counters = PROCESS_MEMORY_COUNTERS()
        counters.cb = ctypes.sizeof(PROCESS_MEMORY_COUNTERS)
        handle = ctypes.windll.kernel32.GetCurrentProcess()
        ok = ctypes.windll.psapi.GetProcessMemoryInfo(
            handle, ctypes.byref(counters), counters.cb
        )
        if ok:
            return int(counters.WorkingSetSize)
        return 0

    try:
        with open("/proc/self/statm", encoding="ascii") as fh:
            pages = int(fh.read().split()[1])
        return pages * os.sysconf("SC_PAGE_SIZE")
    except Exception:
        return 0


def percentile(values: Sequence[float], pct: float) -> float:
    """Compute a linear-interpolated percentile from a sequence of floats."""
    if not values:
        return 0.0
    ordered = sorted(values)
    k = (len(ordered) - 1) * (pct / 100.0)
    low = math.floor(k)
    high = math.ceil(k)
    if low == high:
        return ordered[int(k)]
    return ordered[low] + (ordered[high] - ordered[low]) * (k - low)


class EventLoopLagMonitor:
    """Samples event-loop scheduling lag, live task counts, and peak OS RSS."""

    def __init__(self, interval_s: float = 0.01) -> None:
        self.interval_s = interval_s
        self.max_lag_ms: float = 0.0
        self.peak_tasks: int = 0
        self.peak_rss_bytes: int = 0
        self._stop_event = asyncio.Event()
        self._task: asyncio.Task[None] | None = None

    async def start(self) -> None:
        self._stop_event.clear()
        self.max_lag_ms = 0.0
        self.peak_tasks = len(asyncio.all_tasks())
        self.peak_rss_bytes = get_process_rss_bytes()
        self._task = asyncio.create_task(self._run(), name="event-loop-lag-monitor")

    async def stop(self) -> None:
        self._stop_event.set()
        if self._task is not None:
            await self._task
            self._task = None

    async def _run(self) -> None:
        loop = asyncio.get_running_loop()
        while not self._stop_event.is_set():
            expected = loop.time() + self.interval_s
            await asyncio.sleep(self.interval_s)
            lag_ms = max(0.0, (loop.time() - expected) * 1000.0)
            if lag_ms > self.max_lag_ms:
                self.max_lag_ms = lag_ms
            task_count = len(asyncio.all_tasks())
            if task_count > self.peak_tasks:
                self.peak_tasks = task_count
            rss = get_process_rss_bytes()
            if rss > self.peak_rss_bytes:
                self.peak_rss_bytes = rss


def monotonic_ms_since(start: float) -> float:
    return (time.perf_counter() - start) * 1000.0
