"""Domain transition chains used to seed the repository in a given state."""

from __future__ import annotations

from decimal import Decimal

from tcore.domain import fsm
from tcore.domain.model import Position, new_pending_position
from tests.application.fakes import FILTERS, STRATEGY, SYMBOL, T0, fill


def pending(signal: str = "sig-1") -> list[Position]:
    return [new_pending_position(STRATEGY, SYMBOL, signal, T0)]


def filled(signal: str = "sig-1", qty: str = "0.01") -> list[Position]:
    c = pending(signal)
    return [*c, fsm.transition(c[-1], fsm.EntryResolved((fill(qty),), FILTERS), T0 + 1)]


def protecting(signal: str = "sig-1", qty: str = "0.01") -> list[Position]:
    c = filled(signal, qty)
    return [*c, fsm.transition(c[-1], fsm.ProtectionSubmitted(Decimal("59400.00"), Decimal("61200.00"), FILTERS), T0 + 2)]


def protected(signal: str = "sig-1", qty: str = "0.01") -> list[Position]:
    c = protecting(signal, qty)
    return [*c, fsm.transition(c[-1], fsm.ProtectionAcked(), T0 + 3)]


def emergency(signal: str = "sig-1", qty: str = "0.01") -> list[Position]:
    c = protecting(signal, qty)
    return [*c, fsm.transition(c[-1], fsm.ProtectionRejected("-2010"), T0 + 3)]
