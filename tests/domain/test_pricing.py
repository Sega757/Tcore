from __future__ import annotations

from decimal import Decimal

import pytest

from tcore.domain.errors import InvariantViolationError
from tcore.domain.pricing import entry_order, protection_prices
from tcore.domain.quantize import SymbolFilters


def test_entry_order_caps_price_and_floors_qty(filters: SymbolFilters) -> None:
    o = entry_order(Decimal("100"), Decimal("60000"), Decimal("10"), filters)
    assert (o.limit_price, o.quantity) == (Decimal("60060.00"), Decimal("0.00166"))


def test_entry_order_never_below_ask(filters: SymbolFilters) -> None:
    o = entry_order(Decimal("100"), Decimal("0.05"), Decimal("1"), filters)
    assert o.limit_price == Decimal("0.05")


def test_protection_prices(filters: SymbolFilters) -> None:
    p = protection_prices(Decimal("60000"), Decimal("1"), Decimal("2"), Decimal("10"), filters)
    assert (p.stop_price, p.take_profit_price, p.stop_limit_price) == (
        Decimal("59400.00"),
        Decimal("61200.00"),
        Decimal("59340.60"),
    )


@pytest.mark.parametrize(
    ("avg", "sl", "tp"),
    [("60000", "100", "2"), ("0.01", "1", "0.1"), ("60000", "0", "2")],
)
def test_protection_rejects_degenerate_band(filters: SymbolFilters, avg: str, sl: str, tp: str) -> None:
    with pytest.raises(InvariantViolationError):
        protection_prices(Decimal(avg), Decimal(sl), Decimal(tp), Decimal("10"), filters)


def test_entry_rejects_float(filters: SymbolFilters) -> None:
    with pytest.raises(InvariantViolationError):
        entry_order(100.0, Decimal("60000"), Decimal("10"), filters)  # type: ignore[arg-type]
