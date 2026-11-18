"""Quantity/price math on Decimal. float is rejected everywhere."""

from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import dataclass
from decimal import Decimal

from tcore.domain.errors import InvariantViolationError

_ASSET_RE = re.compile(r"^[A-Z0-9]{2,12}$")
_SYMBOL_RE = re.compile(r"^[A-Z0-9]{2,20}$")


def require_decimal(name: str, value: object, *, positive: bool = False, non_negative: bool = False) -> Decimal:
    if not isinstance(value, Decimal):
        raise InvariantViolationError(f"{name} must be Decimal, got {type(value).__name__}")
    if not value.is_finite():
        raise InvariantViolationError(f"{name} must be finite, got {value}")
    if positive and value <= 0:
        raise InvariantViolationError(f"{name} must be > 0, got {value}")
    if non_negative and value < 0:
        raise InvariantViolationError(f"{name} must be >= 0, got {value}")
    return value


def floor_to_step(value: Decimal, step: Decimal) -> Decimal:
    require_decimal("value", value, non_negative=True)
    require_decimal("step", step, positive=True)
    return (value // step) * step


def is_aligned(value: Decimal, step: Decimal) -> bool:
    require_decimal("value", value)
    require_decimal("step", step, positive=True)
    return value % step == 0


@dataclass(frozen=True, slots=True)
class SymbolFilters:
    """Exchange trading rules for one symbol (LOT_SIZE, PRICE_FILTER, NOTIONAL)."""

    symbol: str
    base_asset: str
    quote_asset: str
    step_size: Decimal
    tick_size: Decimal
    min_qty: Decimal
    min_notional: Decimal

    def __post_init__(self) -> None:
        if not _SYMBOL_RE.fullmatch(self.symbol):
            raise InvariantViolationError(f"symbol {self.symbol!r} invalid")
        for name in ("base_asset", "quote_asset"):
            if not _ASSET_RE.fullmatch(getattr(self, name)):
                raise InvariantViolationError(f"{name} {getattr(self, name)!r} invalid")
        if self.base_asset == self.quote_asset:
            raise InvariantViolationError("base_asset and quote_asset must differ")
        require_decimal("step_size", self.step_size, positive=True)
        require_decimal("tick_size", self.tick_size, positive=True)
        require_decimal("min_qty", self.min_qty, non_negative=True)
        require_decimal("min_notional", self.min_notional, non_negative=True)


@dataclass(frozen=True, slots=True)
class Fill:
    """One execution of an order. commission is charged in commission_asset."""

    qty: Decimal
    price: Decimal
    commission: Decimal
    commission_asset: str

    def __post_init__(self) -> None:
        require_decimal("qty", self.qty, positive=True)
        require_decimal("price", self.price, positive=True)
        require_decimal("commission", self.commission, non_negative=True)
        if not isinstance(self.commission_asset, str) or not _ASSET_RE.fullmatch(self.commission_asset):
            raise InvariantViolationError(f"commission_asset {self.commission_asset!r} invalid")


def average_fill_price(fills: Sequence[Fill]) -> Decimal:
    if not fills:
        raise InvariantViolationError("average price of empty fills is undefined")
    total_qty = sum((f.qty for f in fills), Decimal(0))
    total_quote = sum((f.qty * f.price for f in fills), Decimal(0))
    return total_quote / total_qty


def net_qty_from_fills(fills: Sequence[Fill], filters: SymbolFilters) -> Decimal:
    """executed - commission charged in base asset, floored to step_size."""
    if not fills:
        return Decimal(0)
    executed = sum((f.qty for f in fills), Decimal(0))
    base_commission = sum((f.commission for f in fills if f.commission_asset == filters.base_asset), Decimal(0))
    net = executed - base_commission
    if net < 0:
        raise InvariantViolationError(f"base commission {base_commission} exceeds executed {executed}")
    return floor_to_step(net, filters.step_size)


def is_dust(qty: Decimal, reference_price: Decimal, filters: SymbolFilters) -> bool:
    """True if qty cannot be sold: qty < min_qty or qty*price < min_notional (or zero).

    Note: exchanges may compute notional for MARKET orders from an average price,
    so reference_price is an approximation (L1).
    """
    require_decimal("qty", qty, non_negative=True)
    require_decimal("reference_price", reference_price, positive=True)
    if qty == 0:
        return True
    return qty < filters.min_qty or qty * reference_price < filters.min_notional


def stop_limit_price_for_sell(stop_price: Decimal, offset_bps: Decimal, tick_size: Decimal) -> Decimal:
    """Limit price of a sell stop-limit: stop * (1 - offset_bps/10000), floored to tick.

    Lower limit = higher fill probability in a fast drop, at the cost of worse price.
    """
    require_decimal("stop_price", stop_price, positive=True)
    require_decimal("offset_bps", offset_bps, non_negative=True)
    if offset_bps >= 10000:
        raise InvariantViolationError("offset_bps must be < 10000")
    raw = stop_price * (Decimal(1) - offset_bps / Decimal(10000))
    price = floor_to_step(raw, tick_size)
    if price <= 0:
        raise InvariantViolationError("stop limit price rounds to zero")
    return price
