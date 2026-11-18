"""Risk: LOT_SIZE rejects, unsellable remainder after base-asset commission, float drift."""

from __future__ import annotations

from decimal import Decimal

import pytest

from tcore.domain.errors import InvariantViolationError
from tcore.domain.quantize import (
    Fill,
    SymbolFilters,
    average_fill_price,
    floor_to_step,
    is_aligned,
    is_dust,
    net_qty_from_fills,
)
from tests.domain.conftest import make_fill


def test_floor_to_step_rounds_down_exactly() -> None:
    assert floor_to_step(Decimal("0.123456789"), Decimal("0.00001")) == Decimal("0.12345")
    assert floor_to_step(Decimal("1"), Decimal("0.1")) == Decimal("1")
    assert floor_to_step(Decimal("0"), Decimal("0.1")) == Decimal("0")


def test_floor_rejects_negative_and_float() -> None:
    with pytest.raises(InvariantViolationError):
        floor_to_step(Decimal("-1"), Decimal("0.1"))
    with pytest.raises(InvariantViolationError):
        floor_to_step(0.1, Decimal("0.1"))  # type: ignore[arg-type]
    with pytest.raises(InvariantViolationError):
        floor_to_step(Decimal("NaN"), Decimal("0.1"))


def test_is_aligned() -> None:
    assert is_aligned(Decimal("59000.01"), Decimal("0.01"))
    assert not is_aligned(Decimal("59000.015"), Decimal("0.01"))


def test_commission_in_base_asset_is_subtracted_then_floored(filters: SymbolFilters) -> None:
    fills = (make_fill("0.01", commission="0.00001", asset="BTC"),)
    assert net_qty_from_fills(fills, filters) == Decimal("0.00999")


def test_commission_in_base_with_sub_step_remainder_floors_down(filters: SymbolFilters) -> None:
    fills = (make_fill("0.01", commission="0.0000075", asset="BTC"),)
    assert net_qty_from_fills(fills, filters) == Decimal("0.00999")


@pytest.mark.parametrize("asset", ["USDT", "BNB"])
def test_commission_in_other_asset_is_not_subtracted(filters: SymbolFilters, asset: str) -> None:
    fills = (make_fill("0.01", commission="0.5", asset=asset),)
    assert net_qty_from_fills(fills, filters) == Decimal("0.01")


def test_mixed_fills_only_base_commission_counts(filters: SymbolFilters) -> None:
    fills = (
        make_fill("0.006", commission="0.000006", asset="BTC"),
        make_fill("0.004", commission="0.01", asset="BNB"),
    )
    assert net_qty_from_fills(fills, filters) == Decimal("0.00999")


def test_empty_fills_net_zero(filters: SymbolFilters) -> None:
    assert net_qty_from_fills((), filters) == Decimal("0")


def test_commission_exceeding_executed_is_invariant_violation(filters: SymbolFilters) -> None:
    with pytest.raises(InvariantViolationError):
        net_qty_from_fills((make_fill("0.001", commission="0.002", asset="BTC"),), filters)


def test_average_price_is_volume_weighted() -> None:
    fills = (make_fill("1", price="100"), make_fill("3", price="200"))
    assert average_fill_price(fills) == Decimal("175")


def test_average_of_empty_rejected() -> None:
    with pytest.raises(InvariantViolationError):
        average_fill_price(())


def test_dust_by_min_qty(filters: SymbolFilters) -> None:
    f = SymbolFilters("BTCUSDT", "BTC", "USDT", Decimal("0.00001"), Decimal("0.01"), Decimal("0.001"), Decimal("0"))
    assert is_dust(Decimal("0.0009"), Decimal("60000"), f)
    assert not is_dust(Decimal("0.001"), Decimal("60000"), f)


def test_dust_by_min_notional(filters: SymbolFilters) -> None:
    assert is_dust(Decimal("0.00008"), Decimal("60000"), filters)  # 4.8 < 5
    assert not is_dust(Decimal("0.00009"), Decimal("60000"), filters)  # 5.4 >= 5


def test_zero_is_always_dust() -> None:
    f = SymbolFilters("BTCUSDT", "BTC", "USDT", Decimal("0.00001"), Decimal("0.01"), Decimal("0"), Decimal("0"))
    assert is_dust(Decimal("0"), Decimal("1"), f)


@pytest.mark.parametrize(
    "kwargs",
    [
        {"qty": Decimal("0")},
        {"price": Decimal("-1")},
        {"commission": Decimal("-0.1")},
        {"commission_asset": "btc"},
        {"qty": 0.1},
    ],
)
def test_fill_validation(kwargs: dict) -> None:
    base = {"qty": Decimal("1"), "price": Decimal("1"), "commission": Decimal("0"), "commission_asset": "BTC"}
    base.update(kwargs)
    with pytest.raises(InvariantViolationError):
        Fill(**base)


def test_filters_reject_same_base_and_quote() -> None:
    with pytest.raises(InvariantViolationError):
        SymbolFilters("BTCBTC", "BTC", "BTC", Decimal("1"), Decimal("1"), Decimal("0"), Decimal("0"))


def test_stop_limit_price_offset_floored_to_tick() -> None:
    from tcore.domain.quantize import stop_limit_price_for_sell

    assert stop_limit_price_for_sell(Decimal("59000.00"), Decimal("10"), Decimal("0.01")) == Decimal("58941.00")
    assert stop_limit_price_for_sell(Decimal("59000.00"), Decimal("0"), Decimal("0.01")) == Decimal("59000.00")
    assert stop_limit_price_for_sell(Decimal("1.234"), Decimal("33"), Decimal("0.01")) == Decimal("1.22")


@pytest.mark.parametrize("bps", [Decimal("10000"), Decimal("-1")])
def test_stop_limit_price_rejects_bad_offset(bps: Decimal) -> None:
    from tcore.domain.quantize import stop_limit_price_for_sell

    with pytest.raises(InvariantViolationError):
        stop_limit_price_for_sell(Decimal("100"), bps, Decimal("0.01"))
