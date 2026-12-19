"""Conservative Binance REST rate-limit accounting (TCORE-AUD-1.2).

All elapsed-time decisions use monotonic milliseconds. Header counters expire
only after one full interval has elapsed since their last observation. This is
intentionally conservative: it can keep the entry gate degraded longer than
Binance's fixed window, but it never resumes early based on an assumed reset.
"""
from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation, ROUND_CEILING

_WEIGHT_PREFIX = "X-MBX-USED-WEIGHT-"
_ORDER_PREFIX = "X-MBX-ORDER-COUNT-"
DEFAULT_RATE_LIMIT_PAUSE_MS = 60_000
_MAX_PAUSE_MS = 86_400_000
_INTERVAL_SUFFIX = {"SECOND": "S", "MINUTE": "M", "HOUR": "H", "DAY": "D"}
_WINDOW_RE = re.compile(r"^(?P<count>[1-9][0-9]*)(?P<unit>[SMHD])$")


def _require_ms(name: str, value: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{name} must be int milliseconds")
    if value < 0:
        raise ValueError(f"{name} must be >= 0")
    return value


def _header_counters(headers: Mapping[str, str], prefix: str) -> dict[str, int]:
    out: dict[str, int] = {}
    for key, value in headers.items():
        if not isinstance(key, str) or not isinstance(value, str):
            continue
        upper = key.upper()
        if not upper.startswith(prefix):
            continue
        window = upper[len(prefix):]
        if not _WINDOW_RE.fullmatch(window):
            continue
        try:
            used = int(value.strip())
        except ValueError:
            continue
        if used >= 0:
            out[window] = used
    return out


def parse_used_weight(headers: Mapping[str, str]) -> dict[str, int]:
    """Parse X-MBX-USED-WEIGHT-<window> values."""
    return _header_counters(headers, _WEIGHT_PREFIX)


def parse_order_counts(headers: Mapping[str, str]) -> dict[str, int]:
    """Parse X-MBX-ORDER-COUNT-<window> values."""
    return _header_counters(headers, _ORDER_PREFIX)


def parse_retry_after_ms(
    value: str | None,
    *,
    default_ms: int = DEFAULT_RATE_LIMIT_PAUSE_MS,
) -> int:
    """Convert Binance Retry-After delta-seconds to ms, rounding up safely."""
    _require_ms("default_ms", default_ms)
    if value is None:
        return min(default_ms, _MAX_PAUSE_MS)
    try:
        seconds = Decimal(value.strip())
    except (AttributeError, InvalidOperation, ValueError):
        return min(default_ms, _MAX_PAUSE_MS)
    if not seconds.is_finite() or seconds < 0:
        return min(default_ms, _MAX_PAUSE_MS)
    milliseconds = int((seconds * Decimal(1000)).to_integral_value(rounding=ROUND_CEILING))
    return min(milliseconds, _MAX_PAUSE_MS)


def limits_from_exchange_info(
    rate_limits: Sequence[Mapping[str, object]],
    rate_limit_type: str,
) -> dict[str, int]:
    """Map exchangeInfo rateLimits of one type to windows such as {"1M": 6000}."""
    out: dict[str, int] = {}
    for entry in rate_limits:
        if entry.get("rateLimitType") != rate_limit_type:
            continue
        suffix = _INTERVAL_SUFFIX.get(str(entry.get("interval")))
        num = entry.get("intervalNum")
        limit = entry.get("limit")
        if (
            suffix is None
            or isinstance(num, bool)
            or not isinstance(num, int)
            or num <= 0
            or isinstance(limit, bool)
            or not isinstance(limit, int)
            or limit <= 0
        ):
            continue
        out[f"{num}{suffix}"] = limit
    return out


def _window_duration_ms(window: str) -> int:
    match = _WINDOW_RE.fullmatch(window)
    if match is None:
        raise ValueError(f"unsupported rate-limit window: {window!r}")
    count = int(match.group("count"))
    unit = match.group("unit")
    multiplier = {"S": 1_000, "M": 60_000, "H": 3_600_000, "D": 86_400_000}[unit]
    return count * multiplier


@dataclass
class RateLimitBudget:
    """Latest observed counters and pause deadline, used from one event-loop thread."""

    weight_limits: dict[str, int] = field(default_factory=dict)
    order_limits: dict[str, int] = field(default_factory=dict)
    throttle_ratio: Decimal = Decimal("0.8")
    _used_weight: dict[str, int] = field(default_factory=dict, init=False)
    _used_orders: dict[str, int] = field(default_factory=dict, init=False)
    _weight_observed_at: dict[str, int] = field(default_factory=dict, init=False)
    _orders_observed_at: dict[str, int] = field(default_factory=dict, init=False)
    _paused_until_monotonic_ms: int = field(default=0, init=False)
    _last_monotonic_ms: int | None = field(default=None, init=False)

    def __post_init__(self) -> None:
        if not isinstance(self.throttle_ratio, Decimal) or not self.throttle_ratio.is_finite():
            raise TypeError("throttle_ratio must be a finite Decimal")
        if not (Decimal("0") < self.throttle_ratio <= Decimal("1")):
            raise ValueError("throttle_ratio must be in (0, 1]")
        for group_name, limits in (("weight_limits", self.weight_limits), ("order_limits", self.order_limits)):
            for window, limit in limits.items():
                _window_duration_ms(window)
                if isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0:
                    raise ValueError(f"{group_name}[{window!r}] must be a positive int")

    def _accept_now(self, name: str, value: int) -> int:
        now = _require_ms(name, value)
        if self._last_monotonic_ms is not None and now < self._last_monotonic_ms:
            raise ValueError("monotonic clock moved backwards")
        self._last_monotonic_ms = now
        return now

    def observe_headers(self, headers: Mapping[str, str], observed_at_monotonic_ms: int) -> None:
        """Update counters and their observation time from an actual HTTP response."""
        now = self._accept_now("observed_at_monotonic_ms", observed_at_monotonic_ms)
        weight = parse_used_weight(headers)
        orders = parse_order_counts(headers)
        self._used_weight.update(weight)
        self._used_orders.update(orders)
        for window in weight:
            self._weight_observed_at[window] = now
        for window in orders:
            self._orders_observed_at[window] = now

    def note_rate_limit(self, now_monotonic_ms: int, retry_after_ms: int) -> None:
        now = self._accept_now("now_monotonic_ms", now_monotonic_ms)
        pause = _require_ms("retry_after_ms", retry_after_ms)
        self._paused_until_monotonic_ms = max(self._paused_until_monotonic_ms, now + pause)

    def is_paused(self, now_monotonic_ms: int) -> bool:
        now = self._accept_now("now_monotonic_ms", now_monotonic_ms)
        return now < self._paused_until_monotonic_ms

    def pause_remaining_ms(self, now_monotonic_ms: int) -> int:
        now = self._accept_now("now_monotonic_ms", now_monotonic_ms)
        return max(0, self._paused_until_monotonic_ms - now)

    def _active(self, window: str, now: int, observed_at: Mapping[str, int]) -> bool:
        stamp = observed_at.get(window)
        if stamp is None:
            return False
        if now < stamp:
            raise ValueError("monotonic clock moved backwards")
        return now - stamp < _window_duration_ms(window)

    def weight_utilization(self, now_monotonic_ms: int) -> dict[str, Decimal]:
        now = self._accept_now("now_monotonic_ms", now_monotonic_ms)
        return {
            window: Decimal(used) / Decimal(self.weight_limits[window])
            for window, used in self._used_weight.items()
            if window in self.weight_limits and self._active(window, now, self._weight_observed_at)
        }

    def order_utilization(self, now_monotonic_ms: int) -> dict[str, Decimal]:
        now = self._accept_now("now_monotonic_ms", now_monotonic_ms)
        return {
            window: Decimal(used) / Decimal(self.order_limits[window])
            for window, used in self._used_orders.items()
            if window in self.order_limits and self._active(window, now, self._orders_observed_at)
        }

    def over_threshold(self, now_monotonic_ms: int) -> tuple[str, ...]:
        """Weight windows at or above threshold (legacy name retained for callers)."""
        return tuple(sorted(
            window for window, ratio in self.weight_utilization(now_monotonic_ms).items()
            if ratio >= self.throttle_ratio
        ))

    def order_over_threshold(self, now_monotonic_ms: int) -> tuple[str, ...]:
        return tuple(sorted(
            window for window, ratio in self.order_utilization(now_monotonic_ms).items()
            if ratio >= self.throttle_ratio
        ))

    def should_degrade(self, now_monotonic_ms: int) -> bool:
        now = self._accept_now("now_monotonic_ms", now_monotonic_ms)
        return (
            self.is_paused(now)
            or bool(self.over_threshold(now))
            or bool(self.order_over_threshold(now))
        )
