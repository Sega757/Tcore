"""Reference SignalSourcePort: micro-range breakout. Pure, deterministic, no I/O.

Per symbol, keeps the last `window` mid prices. When the ask breaks above the highest
mid of the full window by more than `breakout_bps`, emits one entry signal and clears
the window (cooldown = the window must refill before the next signal).
This exists to exercise the system end to end; it is not a claim of edge.
"""

from __future__ import annotations

from collections import deque
from decimal import Decimal

from tcore.application.ports import BookTick, EntrySignal
from tcore.domain.errors import InvariantViolationError

_BPS = Decimal(10000)
_TWO = Decimal(2)


class BreakoutSignalSource:
    def __init__(self, window: int = 20, breakout_bps: Decimal = Decimal("5"), prefix: str = "brk") -> None:
        if isinstance(window, bool) or not isinstance(window, int) or window < 2:
            raise InvariantViolationError("window must be an int >= 2")
        if not isinstance(breakout_bps, Decimal) or not breakout_bps.is_finite() or breakout_bps < 0:
            raise InvariantViolationError("breakout_bps must be a finite non-negative Decimal")
        self._window = window
        self._factor = Decimal(1) + breakout_bps / _BPS
        self._prefix = prefix
        self._mids: dict[str, deque[Decimal]] = {}

    def on_tick(self, tick: BookTick) -> EntrySignal | None:
        mids = self._mids.setdefault(tick.symbol, deque(maxlen=self._window))
        signal = None
        if len(mids) == self._window and tick.ask > max(mids) * self._factor:
            signal = EntrySignal(tick.symbol, f"{self._prefix}-{tick.update_id}")
            mids.clear()
        mids.append((tick.bid + tick.ask) / _TWO)
        return signal
