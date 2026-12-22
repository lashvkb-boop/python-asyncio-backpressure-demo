"""Data models for simulated webhook events and benchmark telemetry."""

from __future__ import annotations

from dataclasses import dataclass, field
import time


@dataclass(slots=True)
class WebhookEvent:
    """Simulated incoming webhook payload carrying realistic byte volume."""

    event_id: int
    tenant_id: str
    payload: bytes
    enqueued_at: float = field(default_factory=time.perf_counter)

    @classmethod
    def make(cls, event_id: int, payload_bytes: int = 16_384) -> "WebhookEvent":
        # Allocate a unique buffer per event so Python cannot intern/deduplicate it.
        prefix = f"evt-{event_id:06d}:".encode("ascii")
        pad_len = max(0, payload_bytes - len(prefix))
        payload = prefix + (b"x" * pad_len)
        return cls(
            event_id=event_id,
            tenant_id=f"tenant-{event_id % 16}",
            payload=payload,
        )


@dataclass(slots=True)
class ServiceStats:
    """Runtime counters captured by each service implementation."""

    accepted: int = 0
    processed: int = 0
    rejected: int = 0
    failed: int = 0
    max_in_flight: int = 0
    max_queue_depth: int = 0
    latencies_ms: list[float] = field(default_factory=list)


@dataclass(slots=True)
class BenchmarkResult:
    """Aggregated memory, concurrency, and latency results for one scenario."""

    name: str
    total_submitted: int
    accepted: int
    processed: int
    rejected: int
    failed: int
    producer_elapsed_s: float
    total_elapsed_s: float
    throughput_eps: float
    peak_tracemalloc_mb: float
    retained_tracemalloc_mb: float
    peak_rss_delta_mb: float
    peak_tasks: int
    max_in_flight: int
    max_queue_depth: int
    p50_latency_ms: float
    p95_latency_ms: float
    p99_latency_ms: float
    max_loop_lag_ms: float
