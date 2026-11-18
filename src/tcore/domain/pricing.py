"""Pure order pricing for a long spot position. Decimal only, quantized to exchange filters."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal

from tcore.domain.errors import InvariantViolationError
from tcore.domain.quantize import SymbolFilters, floor_to_step, is_aligned, require_decimal, stop_limit_price_for_sell

_BPS = Decimal(10000)
_PCT = Decimal(100)


@dataclass(frozen=True, slots=True)
class EntryOrder:
    quantity: Decimal
    limit_price: Decimal


@dataclass(frozen=True, slots=True)
class ProtectionPrices:
    stop_price: Decimal
    take_profit_price: Decimal
    stop_limit_price: Decimal


def entry_order(notional: Decimal, ask: Decimal, slippage_bps: Decimal, filters: SymbolFilters) -> EntryOrder:
    """IOC buy: price cap = ask * (1 + slippage), quantity = notional / cap, both floored."""
    require_decimal("notional", notional, positive=True)
    require_decimal("ask", ask, positive=True)
    require_decimal("slippage_bps", slippage_bps, non_negative=True)
    limit = floor_to_step(ask * (Decimal(1) + slippage_bps / _BPS), filters.tick_size)
    if is_aligned(ask, filters.tick_size) and limit < ask:
        limit = ask
    if limit <= 0:
        raise InvariantViolationError("limit price rounds to zero")
    return EntryOrder(quantity=floor_to_step(notional / limit, filters.step_size), limit_price=limit)


def protection_prices(
    avg_entry_price: Decimal,
    stop_loss_pct: Decimal,
    take_profit_pct: Decimal,
    stop_limit_offset_bps: Decimal,
    filters: SymbolFilters,
) -> ProtectionPrices:
    require_decimal("avg_entry_price", avg_entry_price, positive=True)
    require_decimal("stop_loss_pct", stop_loss_pct, positive=True)
    require_decimal("take_profit_pct", take_profit_pct, positive=True)
    if stop_loss_pct >= _PCT:
        raise InvariantViolationError("stop_loss_pct must be < 100")
    stop = floor_to_step(avg_entry_price * (Decimal(1) - stop_loss_pct / _PCT), filters.tick_size)
    take = floor_to_step(avg_entry_price * (Decimal(1) + take_profit_pct / _PCT), filters.tick_size)
    if stop <= 0 or not stop < avg_entry_price < take:
        raise InvariantViolationError(f"invalid protection band stop={stop} entry={avg_entry_price} take={take}")
    return ProtectionPrices(stop, take, stop_limit_price_for_sell(stop, stop_limit_offset_bps, filters.tick_size))
