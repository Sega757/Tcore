"""Risk: signature rejected (-1022) or timestamps outside recvWindow (-1021)."""

from __future__ import annotations

import asyncio
from decimal import Decimal

import pytest

from tcore.application.errors import ClockDriftError
from tcore.infrastructure.binance.signing import TimeSync, build_signed_query, fmt_decimal, sign

# HMAC SHA256 example from the Binance Spot API "SIGNED endpoint security" docs.
DOC_SECRET = b"NhqPtmdSJYdKjVHjA7PZj4Mge3R5YNiP1e3UZjInClVN65XAbvqqM6A7H5fATj0j"
DOC_QUERY = "symbol=LTCBTC&side=BUY&type=LIMIT&timeInForce=GTC&quantity=1&price=0.1&recvWindow=5000&timestamp=1499827319559"
DOC_SIGNATURE = "c8db56825ae71d6d79447849e617115f4a920fa2acdcab2b053c4b2838bd6b71"


def test_official_vector() -> None:
    assert sign(DOC_SECRET, DOC_QUERY) == DOC_SIGNATURE


def test_builder_reproduces_official_query_and_signature() -> None:
    params = [
        ("symbol", "LTCBTC"),
        ("side", "BUY"),
        ("type", "LIMIT"),
        ("timeInForce", "GTC"),
        ("quantity", "1"),
        ("price", "0.1"),
    ]
    assert build_signed_query(params, DOC_SECRET, 1499827319559, 5000) == f"{DOC_QUERY}&signature={DOC_SIGNATURE}"


def test_param_order_changes_signature() -> None:
    a = build_signed_query([("a", "1"), ("b", "2")], DOC_SECRET, 1, 5000)
    b = build_signed_query([("b", "2"), ("a", "1")], DOC_SECRET, 1, 5000)
    assert a.split("&signature=")[1] != b.split("&signature=")[1]


@pytest.mark.parametrize("key", ["signature", "timestamp", "recvWindow"])
def test_reserved_params_rejected(key: str) -> None:
    with pytest.raises(ValueError):
        build_signed_query([(key, "1")], DOC_SECRET, 1)


def test_non_str_values_rejected() -> None:
    with pytest.raises(ValueError):
        build_signed_query([("quantity", Decimal("1"))], DOC_SECRET, 1)  # type: ignore[list-item]


def test_values_are_url_encoded_before_signing() -> None:
    q = build_signed_query([("x", "a b&c")], DOC_SECRET, 1, 5000)
    assert q.startswith("x=a+b%26c&recvWindow=5000&timestamp=1&signature=")


@pytest.mark.parametrize(
    "value,expected",
    [
        (Decimal("1E-7"), "0.0000001"),
        (Decimal("1E+2"), "100"),
        (Decimal("0.00100"), "0.00100"),
        (Decimal("60000.01"), "60000.01"),
    ],
)
def test_fmt_decimal_never_exponent(value: Decimal, expected: str) -> None:
    assert fmt_decimal(value) == expected


@pytest.mark.parametrize("bad", [Decimal("NaN"), Decimal("Infinity"), 1.0])
def test_fmt_decimal_rejects(bad: object) -> None:
    with pytest.raises(ValueError):
        fmt_decimal(bad)  # type: ignore[arg-type]


class FakeMono:
    def __init__(self, values: list[int]) -> None:
        self.values = values

    def __call__(self) -> int:
        return self.values.pop(0)


def _sync(server_ms: int, mono: list[int], max_rtt: int = 1000) -> TimeSync:
    async def fetch() -> int:
        return server_ms

    return TimeSync(fetch, FakeMono(mono), max_rtt_ms=max_rtt, recv_window_ms=5000)


def test_offset_uses_request_midpoint() -> None:
    ts = _sync(1_000_000, [100, 300, 1_000])
    offset = asyncio.run(ts.sync())
    assert offset == 1_000_000 - 200
    assert ts.last_rtt_ms == 200
    assert ts.timestamp_ms() == 1_000 + offset


def test_rtt_above_limit_is_clock_drift() -> None:
    ts = _sync(1, [0, 1001])
    with pytest.raises(ClockDriftError, match="RTT"):
        asyncio.run(ts.sync())
    assert not ts.is_synced


def test_negative_rtt_is_clock_drift() -> None:
    with pytest.raises(ClockDriftError):
        asyncio.run(_sync(1, [500, 400]).sync())


def test_uncertainty_vs_recv_window() -> None:
    async def fetch() -> int:
        return 1

    ts = TimeSync(fetch, FakeMono([0, 1000]), max_rtt_ms=5000, recv_window_ms=1000)
    with pytest.raises(ClockDriftError, match="uncertainty"):
        asyncio.run(ts.sync())


def test_timestamp_before_sync_and_after_invalidate() -> None:
    ts = _sync(10, [0, 10, 20])
    with pytest.raises(ClockDriftError):
        ts.timestamp_ms()
    asyncio.run(ts.sync())
    ts.timestamp_ms()
    ts.invalidate()
    with pytest.raises(ClockDriftError):
        ts.timestamp_ms()
