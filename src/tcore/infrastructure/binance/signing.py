"""HMAC-SHA256 request signing and server-time offset (Binance SIGNED endpoints).

The signed string is exactly the query string that is sent: params in caller order,
then recvWindow, then timestamp. The signature is appended last.
"""

from __future__ import annotations

import hashlib
import hmac
import time
from collections.abc import Awaitable, Callable, Sequence
from decimal import Decimal
from urllib.parse import urlencode

from tcore.application.errors import ClockDriftError

DEFAULT_RECV_WINDOW_MS = 5000
DEFAULT_MAX_RTT_MS = 1000


def fmt_decimal(value: Decimal) -> str:
    """Plain notation, never exponent ('1E-7' would be rejected by the exchange)."""
    if not isinstance(value, Decimal) or not value.is_finite():
        raise ValueError(f"cannot format {value!r}")
    return format(value, "f")


def sign(secret: bytes, payload: str) -> str:
    return hmac.new(secret, payload.encode("utf-8"), hashlib.sha256).hexdigest()


def build_signed_query(
    params: Sequence[tuple[str, str]], secret: bytes, timestamp_ms: int, recv_window_ms: int = DEFAULT_RECV_WINDOW_MS
) -> str:
    for key, value in params:
        if key in ("signature", "timestamp", "recvWindow"):
            raise ValueError(f"{key} is added by the signer")
        if not isinstance(value, str):
            raise ValueError(f"param {key} must be pre-formatted str, got {type(value).__name__}")
    unsigned = urlencode([*params, ("recvWindow", str(recv_window_ms)), ("timestamp", str(timestamp_ms))])
    return f"{unsigned}&signature={sign(secret, unsigned)}"


def _monotonic_ms() -> int:
    return time.monotonic_ns() // 1_000_000


class TimeSync:
    """Keeps server_time - local_monotonic offset; NTP-style midpoint of the request.

    timestamp_ms() = local_monotonic_ms + offset, so wall-clock jumps on the host
    do not affect signed timestamps between syncs.
    """

    def __init__(
        self,
        fetch_server_time_ms: Callable[[], Awaitable[int]],
        monotonic_ms: Callable[[], int] = _monotonic_ms,
        max_rtt_ms: int = DEFAULT_MAX_RTT_MS,
        recv_window_ms: int = DEFAULT_RECV_WINDOW_MS,
    ) -> None:
        if max_rtt_ms <= 0 or recv_window_ms <= 0:
            raise ValueError("max_rtt_ms and recv_window_ms must be positive")
        self._fetch = fetch_server_time_ms
        self._mono = monotonic_ms
        self._max_rtt_ms = max_rtt_ms
        self._recv_window_ms = recv_window_ms
        self._offset_ms: int | None = None
        self.last_rtt_ms: int | None = None

    @property
    def recv_window_ms(self) -> int:
        return self._recv_window_ms

    @property
    def is_synced(self) -> bool:
        return self._offset_ms is not None

    async def sync(self) -> int:
        t0 = self._mono()
        server_ms = await self._fetch()
        t1 = self._mono()
        rtt = t1 - t0
        self.last_rtt_ms = rtt
        if rtt < 0:
            raise ClockDriftError(f"monotonic clock went backwards ({rtt} ms)")
        if rtt > self._max_rtt_ms:
            raise ClockDriftError(f"time sync RTT {rtt} ms > {self._max_rtt_ms} ms, offset unreliable")
        # remaining uncertainty after correction is ~rtt/2; must fit well inside recvWindow
        if rtt // 2 >= self._recv_window_ms // 2:
            raise ClockDriftError(f"offset uncertainty {rtt // 2} ms too large for recvWindow {self._recv_window_ms}")
        self._offset_ms = server_ms - (t0 + rtt // 2)
        return self._offset_ms

    def timestamp_ms(self) -> int:
        if self._offset_ms is None:
            raise ClockDriftError("time not synced: call sync() first")
        return self._mono() + self._offset_ms

    def invalidate(self) -> None:
        self._offset_ms = None
