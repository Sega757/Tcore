"""In-process simulated Binance Spot exchange (REST + bookTicker WS) over real localhost HTTP.

Not a scripted mock: it keeps balances (free/locked), an order book top per symbol,
matches LIMIT IOC/GTC buys against ask, MARKET sells against bid, keeps OCO legs
(LIMIT_MAKER above, STOP_LOSS_LIMIT below) that execute when bid crosses them, verifies
X-MBX-APIKEY + HMAC-SHA256 signatures + recvWindow, and enforces LOT_SIZE / PRICE_FILTER /
NOTIONAL. Used by `tcore benchmark-s2`, end-to-end tests and offline smoke checks.
Response shapes follow the fields the adapter maps (strings for all decimals).
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import time
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from decimal import ROUND_DOWN, Decimal
from typing import Any
from urllib.parse import parse_qsl

from aiohttp import WSMsgType, web
from aiohttp.test_utils import TestServer

_Q8 = Decimal("0.00000001")


def _s(d: Decimal) -> str:
    return format(d, "f")


def _wall_ms() -> int:
    return time.time_ns() // 1_000_000


@dataclass
class SimSymbol:
    symbol: str
    base: str
    quote: str
    step: Decimal = Decimal("0.00001")
    tick: Decimal = Decimal("0.01")
    min_qty: Decimal = Decimal("0.00001")
    min_notional: Decimal = Decimal("5")
    bid: Decimal = Decimal("59999.99")
    ask: Decimal = Decimal("60000.00")
    update_id: int = 1


@dataclass
class Injection:
    """Scripted failure for the next matching request. apply_first: order is applied, then the response hangs."""

    status: int = 0
    code: int = 0
    msg: str = ""
    headers: dict[str, str] = field(default_factory=dict)
    apply_first_hang_s: float | None = None


@dataclass
class SimOrder:
    symbol: str
    order_id: int
    cid: str
    side: str
    type: str
    tif: str
    price: Decimal
    stop_price: Decimal
    orig_qty: Decimal
    executed: Decimal = Decimal(0)
    quote_qty: Decimal = Decimal(0)
    status: str = "NEW"
    list_id: int = -1
    list_cid: str = ""
    triggered: bool = False
    time_ms: int = 0

    def as_json(self) -> dict[str, Any]:
        return {
            "symbol": self.symbol,
            "orderId": self.order_id,
            "orderListId": self.list_id,
            "clientOrderId": self.cid,
            "price": _s(self.price),
            "origQty": _s(self.orig_qty),
            "executedQty": _s(self.executed),
            "cummulativeQuoteQty": _s(self.quote_qty),
            "status": self.status,
            "timeInForce": self.tif,
            "type": self.type,
            "side": self.side,
            "stopPrice": _s(self.stop_price),
            "time": self.time_ms,
            "updateTime": self.time_ms,
            "isWorking": self.status == "NEW",
        }


class SimError(Exception):
    def __init__(self, status: int, code: int, msg: str) -> None:
        super().__init__(msg)
        self.status, self.code, self.msg = status, code, msg


class SimExchange:
    def __init__(
        self,
        api_key: str,
        api_secret: str,
        symbols: tuple[SimSymbol, ...] = (SimSymbol("BTCUSDT", "BTC", "USDT"),),
        *,
        balances: dict[str, Decimal] | None = None,
        fee_rate: Decimal = Decimal("0.001"),
        clock_ms: Callable[[], int] = _wall_ms,
        reuse_final_cid: bool = True,
    ) -> None:
        self.api_key = api_key
        self._secret = api_secret.encode()
        self.symbols = {s.symbol: s for s in symbols}
        self.free: dict[str, Decimal] = dict(balances or {"USDT": Decimal("10000"), "BTC": Decimal("0")})
        self.locked: dict[str, Decimal] = {}
        self.fee_rate = fee_rate
        self.clock_ms = clock_ms
        self.reuse_final_cid = reuse_final_cid
        self.orders: dict[str, SimOrder] = {}
        self.trades: dict[int, list[dict[str, Any]]] = {}
        self.inject: dict[str, list[Injection]] = {}
        self.request_log: list[tuple[str, str]] = []
        self.ws_paused = False
        self._streams: dict[str, set[web.WebSocketResponse]] = {}
        self._next_order_id = 1000
        self._next_list_id = 70
        self._next_trade_id = 1

    # ---- balances ------------------------------------------------------------------------

    def _bal(self, book: dict[str, Decimal], asset: str) -> Decimal:
        return book.get(asset, Decimal(0))

    def _move(self, asset: str, *, free: Decimal = Decimal(0), locked: Decimal = Decimal(0)) -> None:
        self.free[asset] = self._bal(self.free, asset) + free
        self.locked[asset] = self._bal(self.locked, asset) + locked
        if self.free[asset] < 0 or self.locked[asset] < 0:
            raise AssertionError(f"sim balance went negative for {asset}")

    def balance(self, asset: str) -> Decimal:
        return self._bal(self.free, asset) + self._bal(self.locked, asset)

    # ---- market data -----------------------------------------------------------------------

    async def set_book(self, symbol: str, bid: Decimal, ask: Decimal, *, broadcast: bool = True) -> None:
        if not bid < ask:
            raise ValueError("bid must be < ask")
        s = self.symbols[symbol]
        s.bid, s.ask = bid, ask
        s.update_id += 1
        self._match_ocos(s)
        if broadcast and not self.ws_paused:
            await self._broadcast(s)

    def book_message(self, s: SimSymbol) -> str:
        return json.dumps({"u": s.update_id, "s": s.symbol, "b": _s(s.bid), "B": "1.50000000", "a": _s(s.ask), "A": "2.00000000"})

    async def _broadcast(self, s: SimSymbol) -> None:
        msg = self.book_message(s)
        for ws in list(self._streams.get(s.symbol, ())):
            if ws.closed:
                self._streams[s.symbol].discard(ws)
                continue
            await ws.send_str(msg)

    async def drop_streams(self) -> None:
        """Server-side disconnect of every market-data connection."""
        for conns in self._streams.values():
            for ws in list(conns):
                await ws.close()
            conns.clear()

    def stream_count(self, symbol: str) -> int:
        return sum(1 for ws in self._streams.get(symbol, ()) if not ws.closed)

    # ---- matching --------------------------------------------------------------------------

    def _new_id(self) -> int:
        self._next_order_id += 1
        return self._next_order_id

    def _trade(self, o: SimOrder, qty: Decimal, price: Decimal, commission: Decimal, asset: str) -> None:
        quote = qty * price
        o.executed += qty
        o.quote_qty += quote
        self.trades.setdefault(o.order_id, []).append(
            {
                "symbol": o.symbol,
                "id": self._next_trade_id,
                "orderId": o.order_id,
                "price": _s(price),
                "qty": _s(qty),
                "quoteQty": _s(quote),
                "commission": _s(commission),
                "commissionAsset": asset,
                "time": self.clock_ms(),
                "isBuyer": o.side == "BUY",
                "isMaker": False,
                "isBestMatch": True,
            }
        )
        self._next_trade_id += 1

    def _buy_fill(self, s: SimSymbol, o: SimOrder, from_locked: bool) -> None:
        cost = o.orig_qty * s.ask
        commission = (o.orig_qty * self.fee_rate).quantize(_Q8, ROUND_DOWN)
        if from_locked:
            self._move(s.quote, locked=-(o.orig_qty * o.price), free=o.orig_qty * o.price - cost)
        else:
            self._move(s.quote, free=-cost)
        self._move(s.base, free=o.orig_qty - commission)
        self._trade(o, o.orig_qty, s.ask, commission, s.base)
        o.status = "FILLED"

    def _sell_fill(self, s: SimSymbol, o: SimOrder, price: Decimal) -> None:
        proceeds = o.orig_qty * price
        commission = (proceeds * self.fee_rate).quantize(_Q8, ROUND_DOWN)
        self._move(s.base, locked=-o.orig_qty)
        self._move(s.quote, free=proceeds - commission)
        self._trade(o, o.orig_qty, price, commission, s.quote)
        o.status = "FILLED"

    def _match_ocos(self, s: SimSymbol) -> None:
        for o in list(self.orders.values()):
            if o.symbol != s.symbol or o.status != "NEW" or o.side != "SELL" or o.list_id < 0:
                continue
            if o.type == "LIMIT_MAKER" and s.bid >= o.price:
                self._sell_fill(s, o, o.price)
            elif o.type == "STOP_LOSS_LIMIT":
                if not o.triggered and s.bid <= o.stop_price:
                    o.triggered = True
                if o.triggered and s.bid >= o.price:
                    self._sell_fill(s, o, s.bid)
            if o.status == "FILLED":
                for other in self.orders.values():
                    if other.list_id == o.list_id and other is not o and other.status == "NEW":
                        other.status = "EXPIRED"

    # ---- validation ------------------------------------------------------------------------

    def _check_filters(self, s: SimSymbol, qty: Decimal, price: Decimal) -> None:
        if qty < s.min_qty or qty % s.step != 0:
            raise SimError(400, -1013, "Filter failure: LOT_SIZE")
        if price % s.tick != 0:
            raise SimError(400, -1013, "Filter failure: PRICE_FILTER")
        if qty * price < s.min_notional:
            raise SimError(400, -1013, "Filter failure: NOTIONAL")

    def _check_cid(self, cid: str) -> None:
        existing = self.orders.get(cid)
        if existing is None:
            return
        if existing.status == "NEW" or not self.reuse_final_cid:
            raise SimError(400, -2010, "Duplicate order sent.")

    # ---- request plumbing ------------------------------------------------------------------

    @staticmethod
    def _err(status: int, code: int, msg: str, headers: dict[str, str] | None = None) -> web.Response:
        return web.json_response({"code": code, "msg": msg}, status=status, headers=headers)

    def _signed(self, request: web.Request) -> dict[str, str]:
        if request.headers.get("X-MBX-APIKEY") != self.api_key:
            raise SimError(401, -2014, "API-key format invalid.")
        raw = request.query_string
        if "&signature=" not in raw:
            raise SimError(400, -1102, "Mandatory parameter 'signature' was not sent.")
        unsigned, signature = raw.rsplit("&signature=", 1)
        expected = hmac.new(self._secret, unsigned.encode(), hashlib.sha256).hexdigest()
        if not hmac.compare_digest(expected, signature):
            raise SimError(400, -1022, "Signature for this request is not valid.")
        params = dict(parse_qsl(unsigned))
        ts, window, now = int(params["timestamp"]), int(params.get("recvWindow", "5000")), self.clock_ms()
        if ts > now + 1000 or now - ts > window:
            raise SimError(400, -1021, "Timestamp for this request is outside of the recvWindow.")
        return params

    def _injection(self, request: web.Request) -> Injection | None:
        key = f"{request.method} {request.path}"
        queue = self.inject.get(key)
        return queue.pop(0) if queue else None

    def _symbol(self, params: dict[str, str]) -> SimSymbol:
        s = self.symbols.get(params.get("symbol", ""))
        if s is None:
            raise SimError(400, -1121, "Invalid symbol.")
        return s

    def handler(self, fn: Callable[[web.Request, dict[str, str]], Any], *, signed: bool) -> Callable[[web.Request], Any]:
        async def wrapped(request: web.Request) -> web.StreamResponse:
            self.request_log.append((request.method, request.path))
            inj = self._injection(request)
            try:
                params = self._signed(request) if signed else dict(request.query)
                if inj is not None and inj.apply_first_hang_s is None:
                    return self._err(inj.status, inj.code, inj.msg, inj.headers)
                result = fn(request, params)
                if asyncio.iscoroutine(result):
                    result = await result
                if inj is not None and inj.apply_first_hang_s is not None:
                    await asyncio.sleep(inj.apply_first_hang_s)  # applied; the client times out
                return web.json_response(result)
            except SimError as e:
                return self._err(e.status, e.code, e.msg)

        return wrapped

    # ---- REST endpoints --------------------------------------------------------------------

    def _time(self, _: web.Request, __: dict[str, str]) -> dict[str, Any]:
        return {"serverTime": self.clock_ms()}

    def _exchange_info(self, _: web.Request, params: dict[str, str]) -> dict[str, Any]:
        wanted = params.get("symbol")
        out = []
        for s in self.symbols.values():
            if wanted and s.symbol != wanted:
                continue
            out.append(
                {
                    "symbol": s.symbol,
                    "status": "TRADING",
                    "baseAsset": s.base,
                    "quoteAsset": s.quote,
                    "filters": [
                        {"filterType": "PRICE_FILTER", "minPrice": _s(s.tick), "maxPrice": "1000000.00", "tickSize": _s(s.tick)},
                        {"filterType": "LOT_SIZE", "minQty": _s(s.min_qty), "maxQty": "9000.00", "stepSize": _s(s.step)},
                        {"filterType": "NOTIONAL", "minNotional": _s(s.min_notional), "applyMinToMarket": True},
                    ],
                }
            )
        if wanted and not out:
            raise SimError(400, -1121, "Invalid symbol.")
        # rateLimits mirror the documented Binance Spot defaults; the runner refuses
        # to trade when its proactive budget cannot be built (TCORE-AUD-1.2).
        return {
            "symbols": out,
            "rateLimits": [
                {"rateLimitType": "REQUEST_WEIGHT", "interval": "MINUTE", "intervalNum": 1, "limit": 6000},
                {"rateLimitType": "ORDERS", "interval": "SECOND", "intervalNum": 10, "limit": 50},
                {"rateLimitType": "ORDERS", "interval": "DAY", "intervalNum": 1, "limit": 160000},
            ],
        }

    def _ticker_price(self, _: web.Request, params: dict[str, str]) -> dict[str, Any]:
        s = self._symbol(params)
        return {"symbol": s.symbol, "price": _s(s.bid)}

    def _post_order(self, _: web.Request, p: dict[str, str]) -> dict[str, Any]:
        s = self._symbol(p)
        cid = p["newClientOrderId"]
        self._check_cid(cid)
        qty = Decimal(p["quantity"])
        o = SimOrder(
            s.symbol,
            self._new_id(),
            cid,
            p["side"],
            p["type"],
            p.get("timeInForce", "GTC"),
            Decimal(p.get("price", "0")),
            Decimal(0),
            qty,
            time_ms=self.clock_ms(),
        )
        if o.side == "BUY" and o.type == "LIMIT":
            self._check_filters(s, qty, o.price)
            if self._bal(self.free, s.quote) < qty * o.price:
                raise SimError(400, -2010, "Account has insufficient balance for requested action.")
            if o.price >= s.ask:
                self._buy_fill(s, o, from_locked=False)
            elif o.tif == "IOC":
                o.status = "EXPIRED"
            else:
                self._move(s.quote, free=-(qty * o.price), locked=qty * o.price)
        elif o.side == "SELL" and o.type == "MARKET":
            self._check_filters(s, qty, s.bid.quantize(s.tick))
            if self._bal(self.free, s.base) < qty:
                raise SimError(400, -2010, "Account has insufficient balance for requested action.")
            self._move(s.base, free=-qty, locked=qty)
            self._sell_fill(s, o, s.bid)
        else:
            raise SimError(400, -1116, "Invalid orderType.")
        self.orders[cid] = o
        body = o.as_json()
        body["fills"] = [
            {k: t[k] for k in ("price", "qty", "commission", "commissionAsset")} for t in self.trades.get(o.order_id, [])
        ]
        return body

    def _post_oco(self, _: web.Request, p: dict[str, str]) -> dict[str, Any]:
        s = self._symbol(p)
        if p.get("side") != "SELL" or p.get("aboveType") != "LIMIT_MAKER" or p.get("belowType") != "STOP_LOSS_LIMIT":
            raise SimError(400, -1102, "Unsupported OCO shape for sim (SELL, LIMIT_MAKER above, STOP_LOSS_LIMIT below).")
        if "belowTimeInForce" not in p:
            raise SimError(400, -1102, "Mandatory parameter 'belowTimeInForce' was not sent.")
        qty, tp = Decimal(p["quantity"]), Decimal(p["abovePrice"])
        stop, stop_limit = Decimal(p["belowStopPrice"]), Decimal(p["belowPrice"])
        for c in (p["listClientOrderId"], p["aboveClientOrderId"], p["belowClientOrderId"]):
            self._check_cid(c)
        self._check_filters(s, qty, tp)
        self._check_filters(s, qty, stop_limit)
        if tp <= s.bid:
            raise SimError(400, -2010, "Order would immediately match and take.")
        if stop >= s.bid:
            raise SimError(400, -2010, "Order would immediately trigger.")
        if self._bal(self.free, s.base) < qty:
            raise SimError(400, -2010, "Account has insufficient balance for requested action.")
        self._move(s.base, free=-qty, locked=qty)
        self._next_list_id += 1
        lid, now = self._next_list_id, self.clock_ms()
        above = SimOrder(
            s.symbol,
            self._new_id(),
            p["aboveClientOrderId"],
            "SELL",
            "LIMIT_MAKER",
            "GTC",
            tp,
            Decimal(0),
            qty,
            list_id=lid,
            list_cid=p["listClientOrderId"],
            time_ms=now,
        )
        below = SimOrder(
            s.symbol,
            self._new_id(),
            p["belowClientOrderId"],
            "SELL",
            "STOP_LOSS_LIMIT",
            "GTC",
            stop_limit,
            stop,
            qty,
            list_id=lid,
            list_cid=p["listClientOrderId"],
            time_ms=now,
        )
        self.orders[above.cid] = above
        self.orders[below.cid] = below
        return self._list_json(lid, p["listClientOrderId"], s.symbol, (above, below))

    def _list_json(self, lid: int, list_cid: str, symbol: str, legs: tuple[SimOrder, ...]) -> dict[str, Any]:
        done = all(o.status != "NEW" for o in legs)
        return {
            "orderListId": lid,
            "contingencyType": "OCO",
            "listStatusType": "ALL_DONE" if done else "EXEC_STARTED",
            "listOrderStatus": "ALL_DONE" if done else "EXECUTING",
            "listClientOrderId": list_cid,
            "symbol": symbol,
            "orders": [{"symbol": symbol, "orderId": o.order_id, "clientOrderId": o.cid} for o in legs],
        }

    def _get_order(self, _: web.Request, p: dict[str, str]) -> dict[str, Any]:
        o = self.orders.get(p.get("origClientOrderId", ""))
        if o is None or o.symbol != p.get("symbol"):
            raise SimError(400, -2013, "Order does not exist.")
        return o.as_json()

    def _release(self, s: SimSymbol, o: SimOrder) -> None:
        if o.side == "BUY":
            self._move(s.quote, locked=-(o.orig_qty * o.price), free=o.orig_qty * o.price)

    def _delete_order(self, _: web.Request, p: dict[str, str]) -> dict[str, Any]:
        s = self._symbol(p)
        o = self.orders.get(p.get("origClientOrderId", ""))
        if o is None or o.status != "NEW" or o.list_id >= 0:
            raise SimError(400, -2011, "Unknown order sent.")
        o.status = "CANCELED"
        self._release(s, o)
        return o.as_json()

    def _delete_list(self, _: web.Request, p: dict[str, str]) -> dict[str, Any]:
        s = self._symbol(p)
        legs = tuple(o for o in self.orders.values() if o.list_cid == p.get("listClientOrderId") and o.symbol == s.symbol)
        live = [o for o in legs if o.status == "NEW"]
        if not live:
            raise SimError(400, -2011, "Unknown order list sent.")
        for o in live:
            o.status = "CANCELED"
        self._move(s.base, locked=-live[0].orig_qty, free=live[0].orig_qty)
        return self._list_json(legs[0].list_id, legs[0].list_cid, s.symbol, legs)

    def _my_trades(self, _: web.Request, p: dict[str, str]) -> list[dict[str, Any]]:
        return list(self.trades.get(int(p["orderId"]), []))

    def _open_orders(self, _: web.Request, p: dict[str, str]) -> list[dict[str, Any]]:
        return [o.as_json() for o in self.orders.values() if o.status == "NEW" and o.symbol == p.get("symbol")]

    def _account(self, _: web.Request, __: dict[str, str]) -> dict[str, Any]:
        assets = sorted(set(self.free) | set(self.locked))
        return {
            "balances": [
                {"asset": a, "free": _s(self._bal(self.free, a)), "locked": _s(self._bal(self.locked, a))} for a in assets
            ]
        }

    # ---- WS --------------------------------------------------------------------------------

    async def _ws(self, request: web.Request) -> web.WebSocketResponse:
        stream = request.match_info["stream"]
        symbol = stream.split("@", 1)[0].upper()
        if symbol not in self.symbols or not stream.endswith("@bookTicker"):
            raise web.HTTPNotFound()
        ws = web.WebSocketResponse(heartbeat=None)
        await ws.prepare(request)
        self._streams.setdefault(symbol, set()).add(ws)
        try:
            async for msg in ws:
                if msg.type is WSMsgType.ERROR:
                    break
        finally:
            self._streams[symbol].discard(ws)
        return ws

    def app(self) -> web.Application:
        app = web.Application()
        r = app.router
        r.add_get("/api/v3/time", self.handler(self._time, signed=False))
        r.add_get("/api/v3/exchangeInfo", self.handler(self._exchange_info, signed=False))
        r.add_get("/api/v3/ticker/price", self.handler(self._ticker_price, signed=False))
        r.add_post("/api/v3/order", self.handler(self._post_order, signed=True))
        r.add_get("/api/v3/order", self.handler(self._get_order, signed=True))
        r.add_delete("/api/v3/order", self.handler(self._delete_order, signed=True))
        r.add_post("/api/v3/orderList/oco", self.handler(self._post_oco, signed=True))
        r.add_delete("/api/v3/orderList", self.handler(self._delete_list, signed=True))
        r.add_get("/api/v3/myTrades", self.handler(self._my_trades, signed=True))
        r.add_get("/api/v3/openOrders", self.handler(self._open_orders, signed=True))
        r.add_get("/api/v3/account", self.handler(self._account, signed=True))
        r.add_get("/ws/{stream}", self._ws)
        return app


@dataclass(frozen=True)
class SimEndpoints:
    rest_url: str
    ws_url: str


@asynccontextmanager
async def serve(sim: SimExchange) -> AsyncIterator[SimEndpoints]:
    server = TestServer(sim.app())
    await server.start_server()
    base = str(server.make_url("")).rstrip("/")
    try:
        yield SimEndpoints(rest_url=base, ws_url=base.replace("http://", "ws://", 1))
    finally:
        await sim.drop_streams()
        await server.close()
