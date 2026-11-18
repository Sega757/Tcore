"""Shared builders for domain tests."""

from __future__ import annotations

from decimal import Decimal

import pytest

from tcore.domain import fsm
from tcore.domain.model import Position, new_pending_position
from tcore.domain.quantize import Fill, SymbolFilters

STRATEGY = "moonstrike"
SYMBOL = "BTCUSDT"
SIGNAL = "sig-0001"
T0 = 1_700_000_000_000


@pytest.fixture
def filters() -> SymbolFilters:
    return SymbolFilters(
        symbol=SYMBOL,
        base_asset="BTC",
        quote_asset="USDT",
        step_size=Decimal("0.00001"),
        tick_size=Decimal("0.01"),
        min_qty=Decimal("0.00001"),
        min_notional=Decimal("5"),
    )


def make_fill(qty: str, price: str = "60000", commission: str = "0", asset: str = "USDT") -> Fill:
    return Fill(qty=Decimal(qty), price=Decimal(price), commission=Decimal(commission), commission_asset=asset)


def pending() -> Position:
    return new_pending_position(STRATEGY, SYMBOL, SIGNAL, T0)


def filled(f: SymbolFilters, qty: str = "0.01") -> Position:
    return fsm.transition(pending(), fsm.EntryResolved(fills=(make_fill(qty),), filters=f), T0 + 1)


def protecting(f: SymbolFilters) -> Position:
    return fsm.transition(filled(f), fsm.ProtectionSubmitted(Decimal("59000.00"), Decimal("62000.00"), f), T0 + 2)


def protected(f: SymbolFilters) -> Position:
    return fsm.transition(protecting(f), fsm.ProtectionAcked(), T0 + 3)


def emergency(f: SymbolFilters) -> Position:
    return fsm.transition(protecting(f), fsm.ProtectionRejected(reason="-2010"), T0 + 3)


def mismatch(f: SymbolFilters) -> Position:
    return fsm.transition(protected(f), fsm.ProtectionMissing(), T0 + 4)
