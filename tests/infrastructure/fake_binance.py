"""Local fake of the Binance Spot REST/WS surface used by the adapter.

Real HTTP over localhost (aiohttp.web): verifies X-MBX-APIKEY and the HMAC
signature of the exact query string, and replays scripted behaviours.
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import parse_qsl

from aiohttp import web
from aiohttp.test_utils import TestServer

API_KEY = "testkey" + "A" * 57
API_SECRET = "testsecret" + "b" * 54
SERVER_TIME = 1_700_000_000_000

EXCHANGE_INFO: dict[str, Any] = {
    "symbols": [
        {
            "symbol": "BTCUSDT",
            "status": "TRADING",
            "baseAsset": "BTC",
            "quoteAsset": "USDT",
            "filters": [
                {"filterType": "PRICE_FILTER", "minPrice": "0.01", "maxPrice": "1000000.00", "tickSize": "0.01"},
                {"filterType": "LOT_SIZE", "minQty": "0.00001", "maxQty": "9000.00", "stepSize": "0.00001"},
                {"filterType": "NOTIONAL", "minNotional": "5.00", "applyMinToMarket": True},
            ],
        }
    ],
    "rateLimits": [
        {"rateLimitType": "REQUEST_WEIGHT", "interval": "MINUTE", "intervalNum": 1, "limit": 6000},
        {"rateLimitType": "ORDERS", "interval": "SECOND", "intervalNum": 10, "limit": 50},
        {"rateLimitType": "ORDERS", "interval": "DAY", "intervalNum": 1, "limit": 160000},
    ],
}


@dataclass
class Recorded:
    method: str
    path: str
    params: dict[str, str]
    raw_query: str
    api_key: str | None


@dataclass
class FakeBinance:
    order_mode: str = "fill_base_commission"
    order_delay_s: float = 0.0
    time_delay_s: float = 0.0
    orders: dict[str, dict[str, Any]] = field(default_factory=dict)
    trades: dict[str, list[dict[str, Any]]] = field(default_factory=dict)
    open_orders: list[dict[str, Any]] = field(default_factory=list)
    balances: list[dict[str, Any]] = field(default_factory=list)
    exchange_info: dict[str, Any] = field(default_factory=lambda: json.loads(json.dumps(EXCHANGE_INFO)))
    requests: list[Recorded] = field(default_factory=list)
    force_1021_once: bool = False
    ws_messages: list[str] = field(default_factory=list)
    ws_after: str = "stall"  # stall | close

    # ---- helpers -------------------------------------------------------------------

    @staticmethod
    def err(status: int, code: int, msg: str, headers: dict[str, str] | None = None) -> web.Response:
        return web.json_response({"code": code, "msg": msg}, status=status, headers=headers)

    def _verify(self, request: web.Request) -> web.Response | None:
        raw = request.query_string
        if request.headers.get("X-MBX-APIKEY") != API_KEY:
            return self.err(401, -2014, "API-key format invalid.")
        if "&signature=" not in raw:
            return self.err(400, -1102, "Mandatory parameter 'signature' was not sent.")
        unsigned, signature = raw.rsplit("&signature=", 1)
        expected = hmac.new(API_SECRET.encode(), unsigned.encode(), hashlib.sha256).hexdigest()
        if not hmac.compare_digest(expected, signature):
            return self.err(400, -1022, "Signature for this request is not valid.")
        params = dict(parse_qsl(unsigned))
        if self.force_1021_once:
            self.force_1021_once = False
            return self.err(400, -1021, "Timestamp for this request is outside of the recvWindow.")
        ts, window = int(params["timestamp"]), int(params["recvWindow"])
        if abs(ts - SERVER_TIME) > window:
            return self.err(400, -1021, "Timestamp for this request is outside of the recvWindow.")
        return None

    def _record(self, request: web.Request) -> dict[str, str]:
        raw = request.query_string
        unsigned = raw.rsplit("&signature=", 1)[0]
        params = dict(parse_qsl(unsigned))
        self.requests.append(Recorded(request.method, request.path, params, raw, request.headers.get("X-MBX-APIKEY")))
        return params

    # ---- REST handlers -------------------------------------------------------------

    async def time(self, request: web.Request) -> web.Response:
        self._record(request)
        if self.time_delay_s:
            await asyncio.sleep(self.time_delay_s)
        return web.json_response({"serverTime": SERVER_TIME})

    async def exchange_info_handler(self, request: web.Request) -> web.Response:
        self._record(request)
        return web.json_response(self.exchange_info)

    async def ticker_price(self, request: web.Request) -> web.Response:
        params = self._record(request)
        return web.json_response({"symbol": params["symbol"], "price": "60000.00"})

    async def post_order(self, request: web.Request) -> web.Response:
        params = self._record(request)
        bad = self._verify(request)
        if bad is not None:
            return bad
        mode = self.order_mode
        simple = {
            "http503": lambda: web.Response(status=503, text="Service Unavailable"),
            "unknown_1007": lambda: self.err(408, -1007, "Timeout waiting for response from backend server."),
            "reject_2010": lambda: self.err(400, -2010, "Account has insufficient balance for requested action."),
            "reject_1013": lambda: self.err(400, -1013, "Filter failure: LOT_SIZE"),
            "rate_429": lambda: self.err(429, -1003, "Too many requests.", {"Retry-After": "7"}),
            "ban_418": lambda: self.err(418, -1003, "Way too many requests; IP banned.", {"Retry-After": "120"}),
            "ts_1021": lambda: self.err(400, -1021, "Timestamp for this request is outside of the recvWindow."),
            "auth_2015": lambda: self.err(401, -2015, "Invalid API-key, IP, or permissions for action."),
            "waf_403": lambda: web.Response(status=403, text="Forbidden"),
            "geo_451": lambda: web.Response(status=451, text="Unavailable For Legal Reasons"),
            "garbage": lambda: web.Response(status=200, text="not json"),
        }
        if mode in simple:
            return simple[mode]()
        qty = params["quantity"]
        base = {
            "symbol": params["symbol"],
            "orderId": 4242,
            "clientOrderId": params["newClientOrderId"],
            "transactTime": SERVER_TIME,
            "price": params.get("price", "0.00000000"),
            "origQty": qty,
            "type": params["type"],
            "side": params["side"],
        }
        if mode == "fill_base_commission":
            fills = [
                {"price": "60000.00", "qty": "0.00600", "commission": "0.00000600", "commissionAsset": "BTC"},
                {"price": "60010.00", "qty": "0.00400", "commission": "0.00000400", "commissionAsset": "BTC"},
            ]
            order = {**base, "executedQty": "0.01000", "status": "FILLED", "fills": fills}
        elif mode == "fill_mixed_commission":
            fills = [
                {"price": "60000.00", "qty": "0.00600", "commission": "0.00000600", "commissionAsset": "BTC"},
                {"price": "60010.00", "qty": "0.00400", "commission": "0.00012000", "commissionAsset": "BNB"},
            ]
            order = {**base, "executedQty": "0.01000", "status": "FILLED", "fills": fills}
        elif mode == "partial_ioc":
            fills = [{"price": "60000.00", "qty": "0.00300", "commission": "0.0009", "commissionAsset": "BNB"}]
            order = {**base, "executedQty": "0.00300", "status": "EXPIRED", "fills": fills}
        elif mode == "expired_zero":
            order = {**base, "executedQty": "0.00000000", "status": "EXPIRED", "fills": []}
        else:
            raise RuntimeError(f"unknown order_mode {mode}")
        # accepted by the "matching engine" first; only the response is delayed
        self.orders[params["newClientOrderId"]] = {k: v for k, v in order.items() if k != "fills"}
        if self.order_delay_s:
            await asyncio.sleep(self.order_delay_s)
        return web.json_response(order)

    async def get_order(self, request: web.Request) -> web.Response:
        params = self._record(request)
        bad = self._verify(request)
        if bad is not None:
            return bad
        order = self.orders.get(params["origClientOrderId"])
        if order is None:
            return self.err(400, -2013, "Order does not exist.")
        return web.json_response(order)

    async def delete_order(self, request: web.Request) -> web.Response:
        params = self._record(request)
        bad = self._verify(request)
        if bad is not None:
            return bad
        order = self.orders.get(params["origClientOrderId"])
        if order is None or order["status"] != "NEW":
            return self.err(400, -2011, "Unknown order sent.")
        order["status"] = "CANCELED"
        return web.json_response(order)

    async def post_oco(self, request: web.Request) -> web.Response:
        params = self._record(request)
        bad = self._verify(request)
        if bad is not None:
            return bad
        if self.order_mode == "reject_2010":
            return self.err(400, -2010, "Order would immediately trigger.")
        return web.json_response(
            {
                "orderListId": 77,
                "contingencyType": "OCO",
                "listStatusType": "EXEC_STARTED",
                "listOrderStatus": "EXECUTING",
                "listClientOrderId": params["listClientOrderId"],
                "symbol": params["symbol"],
                "orders": [
                    {"symbol": params["symbol"], "orderId": 1, "clientOrderId": params["aboveClientOrderId"]},
                    {"symbol": params["symbol"], "orderId": 2, "clientOrderId": params["belowClientOrderId"]},
                ],
            }
        )

    async def my_trades(self, request: web.Request) -> web.Response:
        params = self._record(request)
        bad = self._verify(request)
        if bad is not None:
            return bad
        return web.json_response(self.trades.get(params["orderId"], []))

    async def open_orders_handler(self, request: web.Request) -> web.Response:
        self._record(request)
        bad = self._verify(request)
        if bad is not None:
            return bad
        return web.json_response(self.open_orders)

    async def account(self, request: web.Request) -> web.Response:
        self._record(request)
        bad = self._verify(request)
        if bad is not None:
            return bad
        return web.json_response({"balances": self.balances})

    # ---- WS --------------------------------------------------------------------------

    async def ws(self, request: web.Request) -> web.WebSocketResponse:
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        for message in self.ws_messages:
            await ws.send_str(message)
        if self.ws_after == "close":
            await ws.close()
        else:
            async for _ in ws:  # stall: send nothing until the client closes
                continue
        return ws

    def app(self) -> web.Application:
        app = web.Application()
        app.router.add_get("/api/v3/time", self.time)
        app.router.add_get("/api/v3/exchangeInfo", self.exchange_info_handler)
        app.router.add_get("/api/v3/ticker/price", self.ticker_price)
        app.router.add_post("/api/v3/order", self.post_order)
        app.router.add_get("/api/v3/order", self.get_order)
        app.router.add_delete("/api/v3/order", self.delete_order)
        app.router.add_post("/api/v3/orderList/oco", self.post_oco)
        app.router.add_get("/api/v3/myTrades", self.my_trades)
        app.router.add_get("/api/v3/openOrders", self.open_orders_handler)
        app.router.add_get("/api/v3/account", self.account)
        app.router.add_get("/ws/btcusdt@bookTicker", self.ws)
        return app


@asynccontextmanager
async def running(fake: FakeBinance) -> AsyncIterator[str]:
    server = TestServer(fake.app())
    await server.start_server()
    try:
        yield str(server.make_url("")).rstrip("/")
    finally:
        await server.close()
