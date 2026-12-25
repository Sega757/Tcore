"""Adapter against a real local HTTP server (no network mocks).

Risks: blind retry after an unknown outcome, raw transport errors leaking,
wrong commission accounting, unsigned or mis-signed requests, silent bad filters.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from decimal import Decimal
from typing import Any, TypeVar

import pytest

from tcore.application.errors import (
    ClockDriftError,
    ExchangeAuthError,
    ExchangeBanError,
    ExchangeGeoBlockedError,
    ExchangeProtocolError,
    ExchangeUnavailableError,
    OrderOutcomeUnknownError,
    OrderRejectedError,
    RateLimitExceededError,
)
from tcore.application.ports import CancelOutcome, ExchangePort, OrderStatus
from tcore.domain import ids
from tcore.domain.errors import InvariantViolationError
from tcore.domain.quantize import net_qty_from_fills
from tcore.infrastructure.binance.mapping import base_commission
from tcore.infrastructure.binance.rest import BinanceSpotRestClient
from tests.infrastructure.fake_binance import API_KEY, API_SECRET, FakeBinance, running

T = TypeVar("T")
SYM = "BTCUSDT"
CID = ids.client_order_id("moonstrike", SYM, "sig-1", ids.Leg.ENTRY, 0)
OCO = ids.oco_client_order_ids("moonstrike", SYM, "sig-1", 0)


def scenario(fake: FakeBinance, body: Callable[[BinanceSpotRestClient], Awaitable[T]], **client_kw: Any) -> T:
    async def go() -> T:
        async with running(fake) as base:
            kw = {"timeout_s": 2.0, **client_kw}
            async with BinanceSpotRestClient(base, kw.pop("api_key", API_KEY), kw.pop("api_secret", API_SECRET), **kw) as c:
                await c.sync_time()
                return await body(c)

    return asyncio.run(go())


def entry(c: BinanceSpotRestClient) -> Awaitable[Any]:
    return c.place_entry_ioc(SYM, CID, Decimal("0.01"), Decimal("60100.00"))


def test_client_satisfies_port() -> None:
    assert isinstance(BinanceSpotRestClient("http://x", API_KEY, API_SECRET), ExchangePort)


# ---- happy paths and payload correctness ----------------------------------------------


def test_entry_ioc_request_shape_signature_and_fills() -> None:
    fake = FakeBinance(order_mode="fill_base_commission")
    result = scenario(fake, entry)
    req = next(r for r in fake.requests if r.method == "POST")
    assert req.api_key == API_KEY
    assert req.params["type"] == "LIMIT" and req.params["timeInForce"] == "IOC"
    assert req.params["newOrderRespType"] == "FULL" and req.params["newClientOrderId"] == CID
    assert req.params["quantity"] == "0.01" and req.params["price"] == "60100.00"
    assert req.params["recvWindow"] == "5000"
    assert result.status is OrderStatus.FILLED and result.exchange_order_id == "4242"
    assert result.executed_qty == Decimal("0.01000")
    assert len(result.fills) == 2
    assert base_commission(result.fills, "BTC") == Decimal("0.00001000")


def test_mixed_commission_only_base_counts_in_net_qty() -> None:
    fake = FakeBinance(order_mode="fill_mixed_commission")

    async def body(c: BinanceSpotRestClient) -> tuple[Any, Any]:
        return await entry(c), await c.get_symbol_filters(SYM)

    result, flt = scenario(fake, body)
    assert base_commission(result.fills, "BTC") == Decimal("0.00000600")
    assert net_qty_from_fills(result.fills, flt) == Decimal("0.00999")


def test_partial_ioc_is_expired_with_executed_qty() -> None:
    result = scenario(FakeBinance(order_mode="partial_ioc"), entry)
    assert result.status is OrderStatus.EXPIRED
    assert result.executed_qty == Decimal("0.00300")


def test_zero_fill_ioc() -> None:
    result = scenario(FakeBinance(order_mode="expired_zero"), entry)
    assert result.status is OrderStatus.EXPIRED and result.fills == () and result.executed_qty == 0


def test_market_sell_shape() -> None:
    fake = FakeBinance()
    emergency = ids.client_order_id("moonstrike", SYM, "sig-1", ids.Leg.EMERGENCY, 0)
    scenario(fake, lambda c: c.place_market_sell(SYM, emergency, Decimal("0.00999")))
    req = next(r for r in fake.requests if r.method == "POST")
    assert req.params["type"] == "MARKET" and req.params["side"] == "SELL"
    assert "price" not in req.params and "timeInForce" not in req.params


def test_exchange_info_to_filters() -> None:
    flt = scenario(FakeBinance(), lambda c: c.get_symbol_filters(SYM))
    assert flt.base_asset == "BTC" and flt.quote_asset == "USDT"
    assert flt.tick_size == Decimal("0.01") and flt.step_size == Decimal("0.00001")
    assert flt.min_qty == Decimal("0.00001") and flt.min_notional == Decimal("5.00")


def test_exchange_info_missing_filter_fails_fast() -> None:
    fake = FakeBinance()
    fake.exchange_info["symbols"][0]["filters"] = fake.exchange_info["symbols"][0]["filters"][:2]
    with pytest.raises(ExchangeProtocolError, match="NOTIONAL"):
        scenario(fake, lambda c: c.get_symbol_filters(SYM))


def test_oco_request_uses_our_three_ids() -> None:
    fake = FakeBinance()
    res = scenario(
        fake,
        lambda c: c.place_protective_oco(
            SYM, OCO, Decimal("0.00999"), Decimal("62000.00"), Decimal("59000.00"), Decimal("58941.00")
        ),
    )
    req = next(r for r in fake.requests if r.path == "/api/v3/orderList/oco")
    p = req.params
    assert p["listClientOrderId"] == OCO.list_id
    assert p["aboveClientOrderId"] == OCO.take_profit_id and p["belowClientOrderId"] == OCO.stop_loss_id
    assert all(ids.is_our_order(p[k]) for k in ("listClientOrderId", "aboveClientOrderId", "belowClientOrderId"))
    assert p["aboveType"] == "LIMIT_MAKER" and p["belowType"] == "STOP_LOSS_LIMIT"
    assert p["belowStopPrice"] == "59000.00" and p["belowPrice"] == "58941.00" and p["belowTimeInForce"] == "GTC"
    assert res.list_client_order_id == OCO.list_id and res.list_order_status == "EXECUTING"


def test_oco_price_order_validated_locally() -> None:
    with pytest.raises(InvariantViolationError):
        scenario(
            FakeBinance(),
            lambda c: c.place_protective_oco(SYM, OCO, Decimal("1"), Decimal("62000"), Decimal("59000"), Decimal("59001")),
        )


def test_oco_rejected() -> None:
    fake = FakeBinance(order_mode="reject_2010")
    with pytest.raises(OrderRejectedError):
        scenario(
            fake, lambda c: c.place_protective_oco(SYM, OCO, Decimal("1"), Decimal("62000"), Decimal("59000"), Decimal("58900"))
        )


def test_refuses_foreign_client_order_id() -> None:
    fake = FakeBinance()
    with pytest.raises(InvariantViolationError):
        scenario(fake, lambda c: c.place_entry_ioc(SYM, "manual_1", Decimal("1"), Decimal("1")))
    assert not any(r.method == "POST" for r in fake.requests)


# ---- query / cancel / trades / account -------------------------------------------------


def test_query_not_found_is_explicit_status() -> None:
    res = scenario(FakeBinance(), lambda c: c.query_order(SYM, CID))
    assert res.status is OrderStatus.NOT_FOUND and res.exchange_order_id is None


def test_query_after_unknown_outcome_finds_order() -> None:
    fake = FakeBinance(order_mode="fill_base_commission", order_delay_s=0.5)

    async def body(c: BinanceSpotRestClient) -> Any:
        with pytest.raises(OrderOutcomeUnknownError):
            await entry(c)
        await asyncio.sleep(0.6)  # server finished processing after our timeout
        return await c.query_order(SYM, CID)

    res = scenario(fake, body, timeout_s=0.2)
    assert res.status is OrderStatus.FILLED
    assert sum(r.method == "POST" for r in fake.requests) == 1  # no blind retry


def test_fills_via_my_trades() -> None:
    fake = FakeBinance()
    fake.trades["4242"] = [
        {
            "symbol": SYM,
            "id": 1,
            "orderId": 4242,
            "price": "60000.00",
            "qty": "0.01000",
            "commission": "0.00001",
            "commissionAsset": "BTC",
        }
    ]
    fills = scenario(fake, lambda c: c.get_order_fills(SYM, "4242"))
    assert fills[0].commission_asset == "BTC" and fills[0].qty == Decimal("0.01000")


def test_cancel_open_and_not_open() -> None:
    fake = FakeBinance()
    fake.orders[CID] = {"orderId": 1, "clientOrderId": CID, "status": "NEW", "executedQty": "0"}

    async def body(c: BinanceSpotRestClient) -> tuple[CancelOutcome, CancelOutcome]:
        return await c.cancel_order(SYM, CID), await c.cancel_order(SYM, CID)

    assert scenario(fake, body) == (CancelOutcome.CANCELED, CancelOutcome.NOT_OPEN)


def test_open_orders_and_balance() -> None:
    fake = FakeBinance()
    fake.open_orders = [{"clientOrderId": OCO.take_profit_id}, {"clientOrderId": "web_manual"}]
    fake.balances = [{"asset": "BTC", "free": "0.004", "locked": "0.006"}, {"asset": "USDT", "free": "100", "locked": "0"}]

    async def body(c: BinanceSpotRestClient) -> tuple[Any, Any, Any]:
        return await c.get_open_order_ids(SYM), await c.get_asset_balance("BTC"), await c.get_asset_balance("ETH")

    open_ids, btc, eth = scenario(fake, body)
    assert open_ids == (OCO.take_profit_id, "web_manual")
    assert btc == Decimal("0.010") and eth == Decimal("0")


# ---- error mapping -------------------------------------------------------------------------


@pytest.mark.parametrize(
    "mode,error",
    [
        ("http503", OrderOutcomeUnknownError),
        ("unknown_1007", OrderOutcomeUnknownError),
        ("reject_2010", OrderRejectedError),
        ("reject_1013", OrderRejectedError),
        ("ts_1021", ClockDriftError),
        ("auth_2015", ExchangeAuthError),
        ("waf_403", ExchangeBanError),
        ("geo_451", ExchangeGeoBlockedError),
        ("garbage", ExchangeProtocolError),
    ],
)
def test_order_error_mapping(mode: str, error: type[Exception]) -> None:
    fake = FakeBinance(order_mode=mode)
    with pytest.raises(error):
        scenario(fake, entry)
    assert sum(r.method == "POST" for r in fake.requests) == 1


def test_geo_blocked_451_is_plain_text_without_json_code() -> None:
    """TCORE-AUD-1.6: 451 bodies are typically text/HTML; no error code is parsed."""
    fake = FakeBinance(order_mode="geo_451")
    with pytest.raises(ExchangeGeoBlockedError) as exc:
        scenario(fake, entry)
    assert exc.value.code == "EXCHANGE_GEOBLOCKED"
    assert exc.value.halts  # persistent configuration failure: retrying cannot succeed


def test_timeout_on_order_is_unknown_not_retried() -> None:
    fake = FakeBinance(order_delay_s=1.0)
    with pytest.raises(OrderOutcomeUnknownError):
        scenario(fake, entry, timeout_s=0.2)
    assert sum(r.method == "POST" for r in fake.requests) == 1


def test_rejected_error_carries_exchange_code() -> None:
    fake = FakeBinance(order_mode="reject_1013")
    with pytest.raises(OrderRejectedError) as exc:
        scenario(fake, entry)
    assert exc.value.exchange_code == -1013 and "LOT_SIZE" in exc.value.exchange_message


def test_429_parses_retry_after_seconds_to_ms() -> None:
    with pytest.raises(RateLimitExceededError) as exc:
        scenario(FakeBinance(order_mode="rate_429"), entry)
    assert exc.value.retry_after_ms == 7000


def test_418_is_ban_and_halts() -> None:
    with pytest.raises(ExchangeBanError) as exc:
        scenario(FakeBinance(order_mode="ban_418"), entry)
    assert exc.value.halts


def test_wrong_secret_is_auth_error() -> None:
    with pytest.raises(ExchangeAuthError):
        scenario(FakeBinance(), lambda c: c.get_open_order_ids(SYM), api_secret="x" * 64)


def test_wrong_api_key_is_auth_error() -> None:
    with pytest.raises(ExchangeAuthError):
        scenario(FakeBinance(), lambda c: c.get_open_order_ids(SYM), api_key="B" * 64)


def test_signed_read_resyncs_once_on_1021() -> None:
    fake = FakeBinance()
    fake.force_1021_once = True
    assert scenario(fake, lambda c: c.get_open_order_ids(SYM)) == ()
    assert sum(r.path == "/api/v3/time" for r in fake.requests) == 2
    assert sum(r.path == "/api/v3/openOrders" for r in fake.requests) == 2


def test_mutation_does_not_auto_retry_on_1021() -> None:
    fake = FakeBinance()
    fake.force_1021_once = True
    with pytest.raises(ClockDriftError):
        scenario(fake, entry)
    assert sum(r.method == "POST" for r in fake.requests) == 1


def test_slow_time_sync_is_clock_drift() -> None:
    fake = FakeBinance(time_delay_s=0.3)

    async def go() -> None:
        async with running(fake) as base, BinanceSpotRestClient(base, API_KEY, API_SECRET, max_rtt_ms=100) as c:
            await c.sync_time()

    with pytest.raises(ClockDriftError):
        asyncio.run(go())


def test_read_timeout_is_unavailable() -> None:
    fake = FakeBinance(time_delay_s=1.0)

    async def go() -> None:
        async with running(fake) as base, BinanceSpotRestClient(base, API_KEY, API_SECRET, timeout_s=0.2) as c:
            await c.sync_time()

    with pytest.raises(ExchangeUnavailableError):
        asyncio.run(go())


def test_connection_refused_on_order_is_unknown() -> None:
    async def go() -> None:
        async with running(FakeBinance()) as base:
            client = BinanceSpotRestClient(base, API_KEY, API_SECRET, timeout_s=0.5)
            await client.open()
            await client.sync_time()
        # server is gone now; the order may or may not have left: treat as unknown
        try:
            await entry(client)
        finally:
            await client.close()

    with pytest.raises(OrderOutcomeUnknownError):
        asyncio.run(go())


def test_closed_client_raises_typed_error() -> None:
    async def go() -> None:
        c = BinanceSpotRestClient("http://127.0.0.1:1", API_KEY, API_SECRET)
        await c.get_open_order_ids(SYM)

    with pytest.raises(ExchangeUnavailableError):
        asyncio.run(go())


def test_reference_price() -> None:
    assert scenario(FakeBinance(), lambda c: c.get_reference_price(SYM)) == Decimal("60000.00")
