"""Pure mapping of Binance JSON payloads to application/domain types.

All numeric fields are parsed from strings into Decimal; float never appears
(responses are decoded with parse_float=Decimal). Anything unexpected raises
ExchangeProtocolError (fail closed).
"""

from __future__ import annotations

from decimal import Decimal, InvalidOperation
from typing import Any

from tcore.application.errors import ExchangeProtocolError
from tcore.application.ports import BookTick, OcoResult, OrderResult, OrderStatus
from tcore.domain.errors import DomainError
from tcore.domain.quantize import Fill, SymbolFilters

_STATUS_MAP: dict[str, OrderStatus] = {
    "NEW": OrderStatus.ACKED,
    "PENDING_NEW": OrderStatus.ACKED,
    "PENDING_CANCEL": OrderStatus.ACKED,
    "PARTIALLY_FILLED": OrderStatus.PARTIALLY_FILLED,
    "FILLED": OrderStatus.FILLED,
    "CANCELED": OrderStatus.CANCELED,
    "REJECTED": OrderStatus.REJECTED,
    "EXPIRED": OrderStatus.EXPIRED,
    "EXPIRED_IN_MATCH": OrderStatus.EXPIRED,
}


def _obj(data: Any, what: str) -> dict[str, Any]:
    if not isinstance(data, dict):
        raise ExchangeProtocolError(f"{what}: expected object, got {type(data).__name__}")
    return data


def _field(data: dict[str, Any], key: str, what: str) -> Any:
    if key not in data:
        raise ExchangeProtocolError(f"{what}: missing field {key!r}")
    return data[key]


def dec(data: dict[str, Any], key: str, what: str) -> Decimal:
    """Binance sends prices/quantities as JSON strings. A bare JSON number means the
    protocol changed: fail closed instead of guessing (even though parse_float=Decimal
    would keep it exact)."""
    raw = _field(data, key, what)
    if not isinstance(raw, str):
        raise ExchangeProtocolError(f"{what}.{key}: expected decimal string, got {type(raw).__name__} (float/number)")
    try:
        value = Decimal(raw)
    except InvalidOperation as exc:
        raise ExchangeProtocolError(f"{what}.{key}: not a decimal: {raw!r}") from exc
    if not value.is_finite():
        raise ExchangeProtocolError(f"{what}.{key}: non-finite {raw!r}")
    return value


def text(data: dict[str, Any], key: str, what: str) -> str:
    raw = _field(data, key, what)
    if not isinstance(raw, str):
        raise ExchangeProtocolError(f"{what}.{key}: expected str")
    return raw


def integer(data: dict[str, Any], key: str, what: str) -> int:
    raw = _field(data, key, what)
    if isinstance(raw, bool) or not isinstance(raw, int):
        raise ExchangeProtocolError(f"{what}.{key}: expected int")
    return raw


def map_status(raw: str) -> OrderStatus:
    try:
        return _STATUS_MAP[raw]
    except KeyError as exc:
        raise ExchangeProtocolError(f"unknown order status {raw!r}") from exc


def parse_fills(items: Any, what: str) -> tuple[Fill, ...]:
    """Works for FULL order response 'fills' and for /myTrades rows (same keys)."""
    if not isinstance(items, list):
        raise ExchangeProtocolError(f"{what}: fills must be a list")
    result = []
    for n, raw in enumerate(items):
        item = _obj(raw, f"{what}[{n}]")
        try:
            result.append(
                Fill(
                    qty=dec(item, "qty", what),
                    price=dec(item, "price", what),
                    commission=dec(item, "commission", what),
                    commission_asset=text(item, "commissionAsset", what),
                )
            )
        except DomainError as exc:
            raise ExchangeProtocolError(f"{what}[{n}]: {exc}") from exc
    return tuple(result)


def base_commission(fills: tuple[Fill, ...], base_asset: str) -> Decimal:
    return sum((f.commission for f in fills if f.commission_asset == base_asset), Decimal(0))


def parse_order(data: Any, *, with_fills: bool) -> OrderResult:
    order = _obj(data, "order")
    fills = parse_fills(order.get("fills", []), "order.fills") if with_fills else ()
    order_id = _field(order, "orderId", "order")
    if isinstance(order_id, bool) or not isinstance(order_id, (int, str)):
        raise ExchangeProtocolError("order.orderId: expected int or str")
    executed = dec(order, "executedQty", "order")
    if with_fills and fills:
        filled_sum = sum((f.qty for f in fills), Decimal(0))
        if filled_sum != executed:
            raise ExchangeProtocolError(f"fills sum {filled_sum} != executedQty {executed}")
    try:
        return OrderResult(
            client_order_id=text(order, "clientOrderId", "order"),
            exchange_order_id=str(order_id),
            status=map_status(text(order, "status", "order")),
            executed_qty=executed,
            fills=fills,
        )
    except DomainError as exc:
        raise ExchangeProtocolError(f"order: {exc}") from exc


def parse_oco(data: Any) -> OcoResult:
    obj = _obj(data, "orderList")
    list_id = _field(obj, "orderListId", "orderList")
    if isinstance(list_id, bool) or not isinstance(list_id, (int, str)):
        raise ExchangeProtocolError("orderList.orderListId: expected int or str")
    return OcoResult(
        list_client_order_id=text(obj, "listClientOrderId", "orderList"),
        order_list_id=str(list_id),
        list_order_status=text(obj, "listOrderStatus", "orderList"),
    )


def parse_symbol_filters(exchange_info: Any, symbol: str) -> SymbolFilters:
    """Fail-fast if the symbol, PRICE_FILTER, LOT_SIZE or NOTIONAL/MIN_NOTIONAL is missing."""
    info = _obj(exchange_info, "exchangeInfo")
    symbols = _field(info, "symbols", "exchangeInfo")
    if not isinstance(symbols, list):
        raise ExchangeProtocolError("exchangeInfo.symbols must be a list")
    matches = [s for s in symbols if isinstance(s, dict) and s.get("symbol") == symbol]
    if len(matches) != 1:
        raise ExchangeProtocolError(f"symbol {symbol} not found exactly once in exchangeInfo")
    sym = matches[0]
    if text(sym, "status", symbol) != "TRADING":
        raise ExchangeProtocolError(f"symbol {symbol} is not TRADING")
    raw_filters = _field(sym, "filters", symbol)
    if not isinstance(raw_filters, list):
        raise ExchangeProtocolError(f"{symbol}.filters must be a list")
    by_type = {f.get("filterType"): f for f in raw_filters if isinstance(f, dict)}
    price = by_type.get("PRICE_FILTER")
    lot = by_type.get("LOT_SIZE")
    notional = by_type.get("NOTIONAL") or by_type.get("MIN_NOTIONAL")
    if price is None or lot is None or notional is None:
        missing = [n for n, f in (("PRICE_FILTER", price), ("LOT_SIZE", lot), ("NOTIONAL|MIN_NOTIONAL", notional)) if f is None]
        raise ExchangeProtocolError(f"{symbol}: missing filters {missing}")
    try:
        return SymbolFilters(
            symbol=symbol,
            base_asset=text(sym, "baseAsset", symbol),
            quote_asset=text(sym, "quoteAsset", symbol),
            step_size=dec(lot, "stepSize", "LOT_SIZE"),
            tick_size=dec(price, "tickSize", "PRICE_FILTER"),
            min_qty=dec(lot, "minQty", "LOT_SIZE"),
            min_notional=dec(notional, "minNotional", "NOTIONAL"),
        )
    except DomainError as exc:
        raise ExchangeProtocolError(f"{symbol}: invalid filters: {exc}") from exc


def parse_balance(account: Any, asset: str) -> Decimal:
    acc = _obj(account, "account")
    balances = _field(acc, "balances", "account")
    if not isinstance(balances, list):
        raise ExchangeProtocolError("account.balances must be a list")
    for raw in balances:
        b = _obj(raw, "balance")
        if b.get("asset") == asset:
            return dec(b, "free", asset) + dec(b, "locked", asset)
    return Decimal(0)


def parse_open_order_ids(data: Any) -> tuple[str, ...]:
    if not isinstance(data, list):
        raise ExchangeProtocolError("openOrders must be a list")
    return tuple(text(_obj(o, "openOrder"), "clientOrderId", "openOrder") for o in data)


def parse_book_ticker(data: Any, expected_symbol: str, received_monotonic_ms: int) -> BookTick:
    """Build a tick stamped in the monotonic domain at socket-parse time (TCORE-AUD-1.12)."""
    msg = _obj(data, "bookTicker")
    symbol = text(msg, "s", "bookTicker")
    if symbol != expected_symbol:
        raise ExchangeProtocolError(f"bookTicker for {symbol}, expected {expected_symbol}")
    try:
        return BookTick(
            symbol=symbol,
            update_id=integer(msg, "u", "bookTicker"),
            bid=dec(msg, "b", "bookTicker"),
            bid_qty=dec(msg, "B", "bookTicker"),
            ask=dec(msg, "a", "bookTicker"),
            ask_qty=dec(msg, "A", "bookTicker"),
            received_monotonic_ms=received_monotonic_ms,
        )
    except DomainError as exc:
        raise ExchangeProtocolError(f"bookTicker: {exc}") from exc


def as_object(data: Any, what: str) -> dict[str, Any]:
    """Public wrapper: require a JSON object."""
    return _obj(data, what)


def parse_ticker_price(data: Any, symbol: str) -> Decimal:
    obj = _obj(data, "tickerPrice")
    if text(obj, "symbol", "tickerPrice") != symbol:
        raise ExchangeProtocolError(f"tickerPrice for wrong symbol, expected {symbol}")
    price = dec(obj, "price", "tickerPrice")
    if price <= 0:
        raise ExchangeProtocolError("tickerPrice.price must be > 0")
    return price
