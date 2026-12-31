"""Shared row-rate limiter for paced ingest."""

from __future__ import annotations

import asyncio
import time


class RowPacer:
    """Token bucket shared by write workers. rate <= 0 disables pacing."""

    def __init__(self, rows_per_sec: float, burst_seconds: float = 2.0):
        self.rate = float(rows_per_sec)
        self.burst = max(1.0, float(burst_seconds))
        self.tokens = 0.0
        self.updated = time.monotonic()
        self.lock = asyncio.Lock()

    @property
    def enabled(self) -> bool:
        return self.rate > 0

    async def acquire(self, rows: int, stop_event: asyncio.Event | None = None) -> bool:
        """Wait until `rows` tokens are available. False if stop_event is set first."""
        if not self.enabled:
            return True
        need = max(1, int(rows))
        while True:
            if stop_event is not None and stop_event.is_set():
                return False
            async with self.lock:
                now = time.monotonic()
                elapsed = max(0.0, now - self.updated)
                # Capacity must admit one max-size batch; a 2s burst at 1111 rows/s
                # is only ~2222 tokens and would stall 4000–8000 row writes forever.
                capacity = max(self.rate * self.burst, float(need))
                self.tokens = min(capacity, self.tokens + elapsed * self.rate)
                self.updated = now
                if self.tokens >= need:
                    self.tokens -= need
                    return True
                wait = (need - self.tokens) / self.rate
            await asyncio.sleep(min(max(wait, 0.001), 1.0))
