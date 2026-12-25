"""bookTicker stream against a real local WebSocket server.

Risks: hanging forever on a silent socket, float in prices, stale/duplicate
updates reordering the book, wrong symbol data, tick age not measurable.
"""

from __future__ import annotations

import asyncio
import json
from decimal import Decimal
from typing import Any

import pytest

from tcore.application.errors import ExchangeProtocolError, FeedClosedError, FeedStalledError
from tcore.application.ports import BookTick
from tcore.infrastructure.binance.ws import BookTickerStream
from tests.infrastructure.fake_binance import FakeBinance, running


class StepClock:
    def __init__(self, start: int = 1_000) -> None:
        self.t = start

    def now_ms(self) -> int:
        self.t += 10
        return self.t

    def monotonic_ms(self) -> int:
        self.t += 10
        return self.t


def msg(u: int, bid: str = "60000.00", ask: str = "60000.01", symbol: str = "BTCUSDT") -> str:
    return json.dumps({"u": u, "s": symbol, "b": bid, "B": "1.5", "a": ask, "A": "2.0"})


def collect(fake: FakeBinance, n: int, read_timeout_s: float = 1.0) -> list[BookTick]:
    async def go() -> list[BookTick]:
        async with (
            running(fake) as base,
            BookTickerStream(base.replace("http", "ws"), "BTCUSDT", StepClock(), read_timeout_s=read_timeout_s) as s,
        ):
            return [await s.next_tick() for _ in range(n)]

    return asyncio.run(go())


def expect(fake: FakeBinance, n_ok: int, error: type[Exception], read_timeout_s: float = 0.3) -> list[BookTick]:
    got: list[BookTick] = []

    async def go() -> None:
        async with (
            running(fake) as base,
            BookTickerStream(base.replace("http", "ws"), "BTCUSDT", StepClock(), read_timeout_s=read_timeout_s) as s,
        ):
            async for tick in s.ticks():
                got.append(tick)

    with pytest.raises(error):
        asyncio.run(go())
    assert len(got) == n_ok
    return got


def test_ticks_parsed_as_decimal_with_local_receive_time() -> None:
    ticks = collect(FakeBinance(ws_messages=[msg(1), msg(2, bid="60001.10")]), 2)
    assert ticks[0].bid == Decimal("60000.00") and isinstance(ticks[0].ask, Decimal)
    assert ticks[1].bid == Decimal("60001.10")
    assert ticks[1].received_monotonic_ms > ticks[0].received_monotonic_ms
    assert ticks[0].age_ms(ticks[0].received_monotonic_ms + 250) == 250


def test_url_is_lowercase_symbol_stream() -> None:
    s = BookTickerStream("wss://example/", "BTCUSDT", StepClock())
    assert s.url == "wss://example/ws/btcusdt@bookTicker"


def test_silent_socket_raises_stalled_not_hang() -> None:
    expect(FakeBinance(ws_messages=[msg(1)], ws_after="stall"), 1, FeedStalledError)


def test_server_close_raises_feed_closed() -> None:
    expect(FakeBinance(ws_messages=[msg(1), msg(2)], ws_after="close"), 2, FeedClosedError)


def test_duplicate_and_stale_updates_skipped() -> None:
    got = expect(FakeBinance(ws_messages=[msg(5), msg(5), msg(3), msg(6)], ws_after="close"), 2, FeedClosedError)
    assert [t.update_id for t in got] == [5, 6]


@pytest.mark.parametrize(
    "bad",
    [
        "not json",
        msg(1, symbol="ETHUSDT"),
        json.dumps({"u": 1, "s": "BTCUSDT", "b": 60000.5, "B": "1", "a": "1", "A": "1"}),
        msg(1, bid="NaN"),
        msg(1, bid="0"),
        json.dumps({"u": 1, "s": "BTCUSDT"}),
    ],
)
def test_malformed_messages_fail_closed(bad: Any) -> None:
    expect(FakeBinance(ws_messages=[bad], ws_after="close"), 0, ExchangeProtocolError)


def test_connect_failure_is_feed_closed() -> None:
    async def go() -> None:
        async with BookTickerStream("ws://127.0.0.1:1", "BTCUSDT", StepClock(), connect_timeout_s=0.5):
            pass

    with pytest.raises(FeedClosedError):
        asyncio.run(go())


def test_next_tick_on_unopened_stream() -> None:
    with pytest.raises(FeedClosedError):
        asyncio.run(BookTickerStream("ws://x", "BTCUSDT", StepClock()).next_tick())
