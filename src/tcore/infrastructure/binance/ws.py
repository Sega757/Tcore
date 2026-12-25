"""bookTicker market data stream (best bid/ask), one symbol per connection.

The read loop is bounded: every receive has a timeout. Silence longer than
read_timeout_s raises FeedStalledError; server close raises FeedClosedError.
The caller owns reconnect policy (backoff + jitter) and REST resync after reconnect.
Ping/pong is handled by aiohttp (autoping), heartbeat detects half-open sockets.
"""

from __future__ import annotations

import json
from collections.abc import AsyncIterator
from decimal import Decimal

import aiohttp

from tcore.application.errors import ExchangeProtocolError, FeedClosedError, FeedStalledError
from tcore.application.ports import BookTick, ClockPort
from tcore.infrastructure.binance import mapping


class BookTickerStream:
    def __init__(
        self,
        ws_base_url: str,
        symbol: str,
        clock: ClockPort,
        *,
        read_timeout_s: float = 5.0,
        connect_timeout_s: float = 10.0,
        heartbeat_s: float = 20.0,
    ) -> None:
        if read_timeout_s <= 0 or connect_timeout_s <= 0 or heartbeat_s <= 0:
            raise ValueError("timeouts must be positive")
        self._url = f"{ws_base_url.rstrip('/')}/ws/{symbol.lower()}@bookTicker"
        self._symbol = symbol
        self._clock = clock
        self._read_timeout_s = read_timeout_s
        self._connect_timeout_s = connect_timeout_s
        self._heartbeat_s = heartbeat_s
        self._session: aiohttp.ClientSession | None = None
        self._ws: aiohttp.ClientWebSocketResponse | None = None
        self.last_update_id: int | None = None

    @property
    def url(self) -> str:
        return self._url

    async def open(self) -> None:
        if self._ws is not None:
            return
        self._session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=None, sock_connect=self._connect_timeout_s))
        try:
            self._ws = await self._session.ws_connect(
                self._url,
                heartbeat=self._heartbeat_s,
                timeout=aiohttp.ClientWSTimeout(ws_receive=None, ws_close=self._connect_timeout_s),
                autoping=True,
            )
        except (TimeoutError, aiohttp.ClientError) as exc:
            await self.close()
            raise FeedClosedError(f"connect failed: {type(exc).__name__}") from exc

    async def close(self) -> None:
        if self._ws is not None:
            await self._ws.close()
            self._ws = None
        if self._session is not None:
            await self._session.close()
            self._session = None

    async def __aenter__(self) -> BookTickerStream:
        await self.open()
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.close()

    async def next_tick(self) -> BookTick:
        if self._ws is None:
            raise FeedClosedError("stream is not open")
        while True:
            try:
                msg = await self._ws.receive(timeout=self._read_timeout_s)
            except TimeoutError as exc:
                raise FeedStalledError(f"no data for {self._read_timeout_s}s on {self._symbol}") from exc
            if msg.type is aiohttp.WSMsgType.TEXT:
                try:
                    data = json.loads(msg.data, parse_float=Decimal)
                except json.JSONDecodeError as exc:
                    raise ExchangeProtocolError(f"bookTicker: invalid JSON: {exc.msg}") from exc
                tick = mapping.parse_book_ticker(data, self._symbol, self._clock.monotonic_ms())
                if self.last_update_id is not None and tick.update_id <= self.last_update_id:
                    continue  # stale or duplicate update
                self.last_update_id = tick.update_id
                return tick
            if msg.type in (aiohttp.WSMsgType.CLOSE, aiohttp.WSMsgType.CLOSING, aiohttp.WSMsgType.CLOSED):
                raise FeedClosedError(f"server closed stream ({self._ws.close_code})")
            if msg.type is aiohttp.WSMsgType.ERROR:
                raise FeedClosedError(f"websocket error: {self._ws.exception()!r}")
            # PING/PONG/BINARY: not data for this stream, keep reading

    async def ticks(self) -> AsyncIterator[BookTick]:
        while True:
            yield await self.next_tick()
