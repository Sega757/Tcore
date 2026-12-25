"""Pure monotonic-time helpers (TCORE-AUD-1.12).

No ambient clock reads. The caller injects both readings and MUST obtain them
from the same monotonic clock domain. A backwards reading is rejected rather
than clamped: silently clamping would hide a clock-domain wiring defect.
"""

from __future__ import annotations

_MS_PER_DAY = 86_400_000


def require_int_ms(name: str, value: int) -> int:
    """Reject bool, floats and negative values at the time boundary."""
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{name} must be int milliseconds, got {type(value).__name__}")
    if value < 0:
        raise ValueError(f"{name} must be >= 0, got {value}")
    return value


def age_ms(now_monotonic_ms: int, received_monotonic_ms: int) -> int:
    """Return elapsed tick age; fail if readings violate monotonic ordering."""
    require_int_ms("now_monotonic_ms", now_monotonic_ms)
    require_int_ms("received_monotonic_ms", received_monotonic_ms)
    if now_monotonic_ms < received_monotonic_ms:
        raise ValueError(
            "monotonic clock moved backwards or readings use different clock domains: "
            f"now={now_monotonic_ms}, received={received_monotonic_ms}"
        )
    return now_monotonic_ms - received_monotonic_ms


def is_stale(now_monotonic_ms: int, received_monotonic_ms: int, max_tick_age_ms: int) -> bool:
    """Age equal to the cap is fresh; only age strictly greater than the cap is stale."""
    require_int_ms("max_tick_age_ms", max_tick_age_ms)
    return age_ms(now_monotonic_ms, received_monotonic_ms) > max_tick_age_ms


def utc_day_start_ms(now_wall_ms: int) -> int:
    """UTC midnight for a wall-clock epoch timestamp; calendar, not elapsed, time."""
    require_int_ms("now_wall_ms", now_wall_ms)
    return now_wall_ms - (now_wall_ms % _MS_PER_DAY)
