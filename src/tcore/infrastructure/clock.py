"""ClockPort implementation: wall-clock epoch milliseconds (exchange timestamps are epoch ms)."""

from __future__ import annotations

import asyncio
import time


class SystemClock:
    def now_ms(self) -> int:
        return time.time_ns() // 1_000_000

    async def sleep_ms(self, ms: int) -> None:
        if ms < 0:
            raise ValueError("ms must be >= 0")
        await asyncio.sleep(ms / 1000)
