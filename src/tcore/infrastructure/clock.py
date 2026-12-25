"""ClockPort implementation.

now_ms(): wall-clock epoch milliseconds (exchange timestamps are epoch ms).
monotonic_ms(): time.monotonic_ns() based milliseconds for elapsed-time decisions;
immune to CLOCK_REALTIME steps (TCORE-AUD-1.12).
"""

from __future__ import annotations

import asyncio
import time


class SystemClock:
    def now_ms(self) -> int:
        return time.time_ns() // 1_000_000

    def monotonic_ms(self) -> int:
        return time.monotonic_ns() // 1_000_000

    async def sleep_ms(self, ms: int) -> None:
        if ms < 0:
            raise ValueError("ms must be >= 0")
        await asyncio.sleep(ms / 1000)
