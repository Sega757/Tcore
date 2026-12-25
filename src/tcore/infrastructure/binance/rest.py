"""Binance Spot REST adapter implementing ExchangePort.

Error policy (nothing raw escapes):
- mutating request + timeout / disconnect / HTTP 5xx / -1007  -> OrderOutcomeUnknownError (never retried)
- read request + transport failure / 5xx                      -> ExchangeUnavailableError
- 429 or -1003 -> RateLimitExceededError(retry_after_ms from Retry-After seconds)
- 418 / 403    -> ExchangeBanError (halt)
- -1021        -> ClockDriftError (signed reads resync once and retry; mutations do not)
- -2010/-1013  -> OrderRejectedError
- -2013 on query -> OrderResult(NOT_FOUND); -2011 on cancel -> CancelOutcome.NOT_OPEN
- -2014/-2015, 401 -> ExchangeAuthError

All params travel in the query string (also for POST/DELETE), so the signed string
is byte-identical to what is sent.

Endpoint parameter names are taken from the Binance Spot API docs from memory (L3,
UNVERIFIED in this session); they are isolated in the request builders below.
"""

from __future__ import annotations

import contextlib
import json
from collections.abc import Callable, Sequence
from decimal import Decimal
from typing import Any
from urllib.parse import urlencode

import aiohttp
from yarl import URL

from tcore.application.errors import (
    ClockDriftError,
    ExchangeApiError,
    ExchangeAuthError,
    ExchangeBanError,
    ExchangeGeoBlockedError,
    ExchangeProtocolError,
    ExchangeUnavailableError,
    OrderOutcomeUnknownError,
    OrderRejectedError,
    RateLimitExceededError,
)
from tcore.application.ports import CancelOutcome, OcoResult, OrderResult, OrderStatus
from tcore.domain import ids
from tcore.domain.errors import InvariantViolationError
from tcore.domain.quantize import Fill, SymbolFilters, require_decimal
from tcore.infrastructure.binance import mapping
from tcore.infrastructure.binance.signing import (
    DEFAULT_MAX_RTT_MS,
    DEFAULT_RECV_WINDOW_MS,
    TimeSync,
    _monotonic_ms,
    build_signed_query,
    fmt_decimal,
)
from tcore.infrastructure.rate_limit import DEFAULT_RATE_LIMIT_PAUSE_MS, RateLimitBudget

_REJECT_CODES = frozenset({-2010, -1013})
_AUTH_CODES = frozenset({-2014, -2015, -1022})
_UNKNOWN_CODES = frozenset({-1007})
CODE_NO_SUCH_ORDER = -2013
CODE_CANCEL_REJECTED = -2011
CODE_INVALID_TIMESTAMP = -1021
CODE_TOO_MANY_REQUESTS = -1003

Params = Sequence[tuple[str, str]]


def _retry_after_ms(headers: Any) -> int | None:
    raw = headers.get("Retry-After") if headers is not None else None
    if raw is None:
        return None
    try:
        seconds = int(str(raw).strip())
    except ValueError:
        return None
    return max(0, seconds) * 1000


class BinanceSpotRestClient:
    def __init__(
        self,
        base_url: str,
        api_key: str,
        api_secret: str,
        *,
        timeout_s: float = 5.0,
        recv_window_ms: int = DEFAULT_RECV_WINDOW_MS,
        max_rtt_ms: int = DEFAULT_MAX_RTT_MS,
        monotonic_ms: Callable[[], int] = _monotonic_ms,
        rate_budget: RateLimitBudget | None = None,
    ) -> None:
        if timeout_s <= 0:
            raise ValueError("timeout_s must be positive")
        self._base = base_url.rstrip("/")
        self._api_key = api_key
        self._secret = api_secret.encode("utf-8")
        self._timeout = aiohttp.ClientTimeout(total=timeout_s)
        self._session: aiohttp.ClientSession | None = None
        self._monotonic = monotonic_ms
        self.rate_budget = rate_budget if rate_budget is not None else RateLimitBudget()
        self.time = TimeSync(self._fetch_server_time, monotonic_ms, max_rtt_ms, recv_window_ms)

    # ---- lifecycle -----------------------------------------------------------------

    async def open(self) -> None:
        if self._session is None:
            self._session = aiohttp.ClientSession(timeout=self._timeout, headers={"X-MBX-APIKEY": self._api_key})

    async def close(self) -> None:
        if self._session is not None:
            await self._session.close()
            self._session = None

    async def __aenter__(self) -> BinanceSpotRestClient:
        await self.open()
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.close()

    # ---- ExchangePort ------------------------------------------------------------------

    async def sync_time(self) -> int:
        return await self.time.sync()

    async def get_reference_price(self, symbol: str) -> Decimal:
        data = await self._request("GET", "/api/v3/ticker/price", [("symbol", symbol)], signed=False, mutating=False)
        return mapping.parse_ticker_price(data, symbol)

    async def get_symbol_filters(self, symbol: str) -> SymbolFilters:
        data = await self._request("GET", "/api/v3/exchangeInfo", [("symbol", symbol)], signed=False, mutating=False)
        return mapping.parse_symbol_filters(data, symbol)

    async def get_rate_limits(self) -> list[dict[str, Any]]:
        """exchangeInfo rateLimits (REQUEST_WEIGHT / ORDERS) for proactive budgeting (TCORE-AUD-1.2).

        One full exchangeInfo call at startup (weight ~20); the runner fails closed when
        the exchange does not publish its limits.
        """
        data = await self._request("GET", "/api/v3/exchangeInfo", [], signed=False, mutating=False)
        obj = mapping.as_object(data, "exchangeInfo")
        limits = obj.get("rateLimits")
        if not isinstance(limits, list):
            raise ExchangeProtocolError("exchangeInfo.rateLimits missing or not a list")
        return limits

    async def place_entry_ioc(self, symbol: str, client_order_id: str, quantity: Decimal, limit_price: Decimal) -> OrderResult:
        self._check_cid(client_order_id)
        params = [
            ("symbol", symbol),
            ("side", "BUY"),
            ("type", "LIMIT"),
            ("timeInForce", "IOC"),
            ("quantity", self._positive(quantity, "quantity")),
            ("price", self._positive(limit_price, "limit_price")),
            ("newClientOrderId", client_order_id),
            ("newOrderRespType", "FULL"),
        ]
        data = await self._request("POST", "/api/v3/order", params, signed=True, mutating=True)
        return mapping.parse_order(data, with_fills=True)

    async def place_market_sell(self, symbol: str, client_order_id: str, quantity: Decimal) -> OrderResult:
        self._check_cid(client_order_id)
        params = [
            ("symbol", symbol),
            ("side", "SELL"),
            ("type", "MARKET"),
            ("quantity", self._positive(quantity, "quantity")),
            ("newClientOrderId", client_order_id),
            ("newOrderRespType", "FULL"),
        ]
        data = await self._request("POST", "/api/v3/order", params, signed=True, mutating=True)
        return mapping.parse_order(data, with_fills=True)

    async def place_protective_oco(
        self,
        symbol: str,
        oco_ids: ids.OcoClientOrderIds,
        quantity: Decimal,
        take_profit_price: Decimal,
        stop_price: Decimal,
        stop_limit_price: Decimal,
    ) -> OcoResult:
        """SELL OCO protecting a long: above = LIMIT_MAKER take-profit, below = STOP_LOSS_LIMIT."""
        for cid in oco_ids.all():
            self._check_cid(cid)
        if not stop_limit_price <= stop_price < take_profit_price:
            raise InvariantViolationError("require stop_limit_price <= stop_price < take_profit_price")
        params = [
            ("symbol", symbol),
            ("listClientOrderId", oco_ids.list_id),
            ("side", "SELL"),
            ("quantity", self._positive(quantity, "quantity")),
            ("aboveType", "LIMIT_MAKER"),
            ("abovePrice", self._positive(take_profit_price, "take_profit_price")),
            ("aboveClientOrderId", oco_ids.take_profit_id),
            ("belowType", "STOP_LOSS_LIMIT"),
            ("belowStopPrice", self._positive(stop_price, "stop_price")),
            ("belowPrice", self._positive(stop_limit_price, "stop_limit_price")),
            ("belowTimeInForce", "GTC"),
            ("belowClientOrderId", oco_ids.stop_loss_id),
        ]
        data = await self._request("POST", "/api/v3/orderList/oco", params, signed=True, mutating=True)
        return mapping.parse_oco(data)

    async def query_order(self, symbol: str, client_order_id: str) -> OrderResult:
        try:
            data = await self._request(
                "GET",
                "/api/v3/order",
                [("symbol", symbol), ("origClientOrderId", client_order_id)],
                signed=True,
                mutating=False,
            )
        except ExchangeApiError as exc:
            if exc.exchange_code == CODE_NO_SUCH_ORDER:
                return OrderResult(client_order_id, None, OrderStatus.NOT_FOUND, Decimal(0))
            raise
        return mapping.parse_order(data, with_fills=False)

    async def get_order_fills(self, symbol: str, exchange_order_id: str) -> tuple[Fill, ...]:
        data = await self._request(
            "GET",
            "/api/v3/myTrades",
            [("symbol", symbol), ("orderId", exchange_order_id)],
            signed=True,
            mutating=False,
        )
        return mapping.parse_fills(data, "myTrades")

    async def cancel_order(self, symbol: str, client_order_id: str) -> CancelOutcome:
        try:
            await self._request(
                "DELETE",
                "/api/v3/order",
                [("symbol", symbol), ("origClientOrderId", client_order_id)],
                signed=True,
                mutating=True,
            )
        except ExchangeApiError as exc:
            if exc.exchange_code in (CODE_CANCEL_REJECTED, CODE_NO_SUCH_ORDER):
                return CancelOutcome.NOT_OPEN
            raise
        return CancelOutcome.CANCELED

    # ---- smoke-test helpers (not part of ExchangePort; used only by `tcore smoke-testnet`) ----

    async def place_resting_limit_buy(self, symbol: str, client_order_id: str, quantity: Decimal, price: Decimal) -> OrderResult:
        """GTC LIMIT BUY far below market: rests on the book, used to probe cid semantics (S3)."""
        self._check_cid(client_order_id)
        params = [
            ("symbol", symbol),
            ("side", "BUY"),
            ("type", "LIMIT"),
            ("timeInForce", "GTC"),
            ("quantity", self._positive(quantity, "quantity")),
            ("price", self._positive(price, "price")),
            ("newClientOrderId", client_order_id),
            ("newOrderRespType", "FULL"),
        ]
        data = await self._request("POST", "/api/v3/order", params, signed=True, mutating=True)
        return mapping.parse_order(data, with_fills=True)

    async def cancel_order_list(self, symbol: str, list_client_order_id: str) -> CancelOutcome:
        self._check_cid(list_client_order_id)
        try:
            await self._request(
                "DELETE",
                "/api/v3/orderList",
                [("symbol", symbol), ("listClientOrderId", list_client_order_id)],
                signed=True,
                mutating=True,
            )
        except ExchangeApiError as exc:
            if exc.exchange_code in (CODE_CANCEL_REJECTED, CODE_NO_SUCH_ORDER):
                return CancelOutcome.NOT_OPEN
            raise
        return CancelOutcome.CANCELED

    async def get_open_order_ids(self, symbol: str) -> tuple[str, ...]:
        data = await self._request("GET", "/api/v3/openOrders", [("symbol", symbol)], signed=True, mutating=False)
        return mapping.parse_open_order_ids(data)

    async def get_asset_balance(self, asset: str) -> Decimal:
        data = await self._request("GET", "/api/v3/account", [("omitZeroBalances", "true")], signed=True, mutating=False)
        return mapping.parse_balance(data, asset)

    # ---- transport ---------------------------------------------------------------------

    async def _fetch_server_time(self) -> int:
        data = await self._request("GET", "/api/v3/time", [], signed=False, mutating=False)
        return mapping.integer(mapping.as_object(data, "time"), "serverTime", "time")

    @staticmethod
    def _check_cid(cid: str) -> None:
        if not ids.is_our_order(cid):
            raise InvariantViolationError(f"refusing to send non-tcore client order id {cid!r}")

    @staticmethod
    def _positive(value: Decimal, name: str) -> str:
        require_decimal(name, value, positive=True)
        return fmt_decimal(value)

    async def _request(self, method: str, path: str, params: Params, *, signed: bool, mutating: bool) -> Any:
        try:
            return await self._request_once(method, path, params, signed=signed, mutating=mutating)
        except ClockDriftError:
            if not signed or mutating:
                raise
            # safe: read-only request, resync and retry exactly once
            self.time.invalidate()
            await self.time.sync()
            return await self._request_once(method, path, params, signed=signed, mutating=mutating)

    async def _request_once(self, method: str, path: str, params: Params, *, signed: bool, mutating: bool) -> Any:
        if self._session is None:
            raise ExchangeUnavailableError("client is not open")
        if signed:
            query = build_signed_query(params, self._secret, self.time.timestamp_ms(), self.time.recv_window_ms)
        else:
            query = urlencode(list(params))
        url = URL(f"{self._base}{path}" + (f"?{query}" if query else ""), encoded=True)
        try:
            async with self._session.request(method, url) as resp:
                body = await resp.text()
                status = resp.status
                headers = resp.headers
        except (TimeoutError, aiohttp.ServerDisconnectedError, aiohttp.ClientPayloadError) as exc:
            if mutating:
                raise OrderOutcomeUnknownError(f"{method} {path}: {type(exc).__name__}") from exc
            raise ExchangeUnavailableError(f"{method} {path}: {type(exc).__name__}") from exc
        except aiohttp.ClientError as exc:
            if mutating:
                raise OrderOutcomeUnknownError(f"{method} {path}: {type(exc).__name__}") from exc
            raise ExchangeUnavailableError(f"{method} {path}: {type(exc).__name__}") from exc
        self._observe_budget(headers)
        try:
            return self._handle_response(method, path, status, headers, body, mutating)
        except RateLimitExceededError as exc:
            pause = exc.retry_after_ms if exc.retry_after_ms is not None else DEFAULT_RATE_LIMIT_PAUSE_MS
            self.rate_budget.note_rate_limit(self._monotonic(), pause)
            raise

    def _observe_budget(self, headers: Any) -> None:
        """Feed observed X-MBX-USED-* counters into the proactive budget (TCORE-AUD-1.2)."""
        with contextlib.suppress(ValueError):
            # monotonic reversal is impossible within one process; budget must never break trading I/O
            self.rate_budget.observe_headers(headers, self._monotonic())

    @staticmethod
    def _handle_response(method: str, path: str, status: int, headers: Any, body: str, mutating: bool) -> Any:
        where = f"{method} {path}"
        try:
            payload = json.loads(body, parse_float=Decimal) if body else None
        except json.JSONDecodeError:
            payload = None
        code = payload.get("code") if isinstance(payload, dict) and isinstance(payload.get("code"), int) else None
        msg = str(payload.get("msg", "")) if isinstance(payload, dict) else body[:200]

        if status == 418:
            raise ExchangeBanError(f"{where}: HTTP 418 IP banned, retry_after_ms={_retry_after_ms(headers)}")
        if status == 403:
            raise ExchangeBanError(f"{where}: HTTP 403 WAF/forbidden")
        if status == 451:
            # typically plain text/HTML without a JSON error code (TCORE-AUD-1.6)
            raise ExchangeGeoBlockedError(f"{where}: HTTP 451 unavailable for legal reasons")
        if status == 429 or code == CODE_TOO_MANY_REQUESTS:
            raise RateLimitExceededError(f"{where}: HTTP {status} {msg}", _retry_after_ms(headers))
        if code in _UNKNOWN_CODES or status >= 500:
            if mutating:
                raise OrderOutcomeUnknownError(f"{where}: HTTP {status} {code} {msg}")
            raise ExchangeUnavailableError(f"{where}: HTTP {status} {code} {msg}")
        if status == 401 or code in _AUTH_CODES:
            raise ExchangeAuthError(f"{where}: HTTP {status} {code} {msg}")
        if code == CODE_INVALID_TIMESTAMP:
            raise ClockDriftError(f"{where}: {msg}")
        if 200 <= status < 300:
            if payload is None:
                raise ExchangeProtocolError(f"{where}: empty or non-JSON success body")
            return payload
        if code in _REJECT_CODES:
            raise OrderRejectedError(code, msg)
        if code is not None:
            raise ExchangeApiError(code, msg, status)
        raise ExchangeProtocolError(f"{where}: HTTP {status} without error code")
