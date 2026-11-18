"""Pure payload mapping. Risk: wrong numbers silently entering the domain."""

from __future__ import annotations

import copy
import json
from decimal import Decimal
from typing import Any

import pytest

from tcore.application.errors import ExchangeProtocolError
from tcore.application.ports import OrderStatus
from tcore.infrastructure.binance import mapping
from tests.infrastructure.fake_binance import EXCHANGE_INFO


def info() -> dict[str, Any]:
    return copy.deepcopy(EXCHANGE_INFO)


def test_legacy_min_notional_filter_accepted() -> None:
    data = info()
    data["symbols"][0]["filters"][2] = {"filterType": "MIN_NOTIONAL", "minNotional": "10.00"}
    assert mapping.parse_symbol_filters(data, "BTCUSDT").min_notional == Decimal("10.00")


@pytest.mark.parametrize("drop", ["PRICE_FILTER", "LOT_SIZE", "NOTIONAL"])
def test_each_required_filter(drop: str) -> None:
    data = info()
    data["symbols"][0]["filters"] = [f for f in data["symbols"][0]["filters"] if f["filterType"] != drop]
    with pytest.raises(ExchangeProtocolError, match="missing filters"):
        mapping.parse_symbol_filters(data, "BTCUSDT")


def test_symbol_not_trading_or_absent() -> None:
    data = info()
    data["symbols"][0]["status"] = "BREAK"
    with pytest.raises(ExchangeProtocolError, match="TRADING"):
        mapping.parse_symbol_filters(data, "BTCUSDT")
    with pytest.raises(ExchangeProtocolError, match="not found"):
        mapping.parse_symbol_filters(info(), "ETHUSDT")


def _order(**over: Any) -> dict[str, Any]:
    base = {
        "orderId": 1,
        "clientOrderId": "tcr_" + "0" * 32,
        "status": "FILLED",
        "executedQty": "0.010",
        "fills": [
            {"price": "100", "qty": "0.006", "commission": "0.000006", "commissionAsset": "BTC"},
            {"price": "101", "qty": "0.004", "commission": "0.1", "commissionAsset": "BNB"},
        ],
    }
    base.update(over)
    return base


def test_order_and_base_commission() -> None:
    o = mapping.parse_order(_order(), with_fills=True)
    assert o.status is OrderStatus.FILLED and mapping.base_commission(o.fills, "BTC") == Decimal("0.000006")


def test_fills_must_sum_to_executed_qty() -> None:
    with pytest.raises(ExchangeProtocolError, match="fills sum"):
        mapping.parse_order(_order(executedQty="0.011"), with_fills=True)


def test_float_numbers_rejected() -> None:
    raw = json.loads(json.dumps(_order()))
    raw["executedQty"] = 0.01
    with pytest.raises(ExchangeProtocolError, match="float"):
        mapping.parse_order(raw, with_fills=False)


@pytest.mark.parametrize(
    "raw,expected",
    [("NEW", OrderStatus.ACKED), ("EXPIRED_IN_MATCH", OrderStatus.EXPIRED), ("PARTIALLY_FILLED", OrderStatus.PARTIALLY_FILLED)],
)
def test_status_map(raw: str, expected: OrderStatus) -> None:
    assert mapping.map_status(raw) is expected


def test_unknown_status_fails_closed() -> None:
    with pytest.raises(ExchangeProtocolError):
        mapping.map_status("SOMETHING_NEW")


def test_balance_is_free_plus_locked() -> None:
    acc = {"balances": [{"asset": "BTC", "free": "0.1", "locked": "0.2"}]}
    assert mapping.parse_balance(acc, "BTC") == Decimal("0.3")
    assert mapping.parse_balance(acc, "XRP") == Decimal("0")
