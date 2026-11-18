"""Risk: illegal transitions, unprotected positions, corrupted state used for decisions."""

from __future__ import annotations

from dataclasses import replace
from decimal import Decimal

import pytest

from tcore.domain import fsm
from tcore.domain.errors import InvalidTransitionError, InvariantViolationError, StateIntegrityError
from tcore.domain.model import Position, PositionState, compute_state_hash, new_pending_position
from tcore.domain.quantize import SymbolFilters
from tests.domain.conftest import (
    SIGNAL,
    STRATEGY,
    SYMBOL,
    T0,
    emergency,
    filled,
    make_fill,
    mismatch,
    pending,
    protected,
    protecting,
)

S = PositionState


def test_new_pending_is_sealed_and_valid() -> None:
    p = pending()
    assert p.state is S.PENDING_BUY
    assert p.version == 1
    assert p.verify_integrity()


def test_happy_path_versions_and_hash(filters: SymbolFilters) -> None:
    p = protected(filters)
    assert p.state is S.PROTECTED_SL_TP
    assert p.version == 4
    assert p.net_qty == Decimal("0.01")
    assert p.verify_integrity()
    closed = fsm.transition(p, fsm.ExitFilled(), T0 + 10)
    assert closed.state is S.CLOSED
    assert closed.net_qty == 0
    assert closed.version == 5
    assert closed.state_hash != p.state_hash


def test_entry_with_base_commission_uses_net_qty(filters: SymbolFilters) -> None:
    ev = fsm.EntryResolved(fills=(make_fill("0.01", commission="0.00001", asset="BTC"),), filters=filters)
    p = fsm.transition(pending(), ev, T0 + 1)
    assert p.state is S.FILLED
    assert p.net_qty == Decimal("0.00999")


def test_entry_zero_fill_abandons(filters: SymbolFilters) -> None:
    p = fsm.transition(pending(), fsm.EntryResolved(fills=(), filters=filters), T0 + 1)
    assert p.state is S.ABANDONED
    assert not p.is_active


def test_entry_dust_goes_to_dust_with_qty(filters: SymbolFilters) -> None:
    p = fsm.transition(pending(), fsm.EntryResolved(fills=(make_fill("0.00008"),), filters=filters), T0 + 1)
    assert p.state is S.DUST
    assert p.net_qty == Decimal("0.00008")
    assert not p.is_active


def test_entry_abandoned_event(filters: SymbolFilters) -> None:
    p = fsm.transition(pending(), fsm.EntryAbandoned(reason="NOT_FOUND"), T0 + 1)
    assert p.state is S.ABANDONED


def test_rejected_protection_goes_to_emergency_then_closed(filters: SymbolFilters) -> None:
    e = emergency(filters)
    assert e.state is S.EMERGENCY_EXIT
    assert fsm.transition(e, fsm.ExitFilled(), T0 + 9).state is S.CLOSED


def test_emergency_exhausted_goes_to_mismatch(filters: SymbolFilters) -> None:
    m = fsm.transition(emergency(filters), fsm.EmergencyAttemptsExhausted(), T0 + 9)
    assert m.state is S.RECONCILE_MISMATCH


def test_protecting_can_close_if_oco_executed_during_downtime(filters: SymbolFilters) -> None:
    assert fsm.transition(protecting(filters), fsm.ExitFilled(), T0 + 9).state is S.CLOSED


def test_operator_resolve_closed(filters: SymbolFilters) -> None:
    assert fsm.transition(mismatch(filters), fsm.OperatorResolveClosed(), T0 + 9).state is S.CLOSED


def test_operator_reprotect(filters: SymbolFilters) -> None:
    ev = fsm.OperatorResolveReprotect(Decimal("0.005"), Decimal("58000.00"), Decimal("63000.00"), filters)
    p = fsm.transition(mismatch(filters), ev, T0 + 9)
    assert p.state is S.PROTECTING
    assert p.net_qty == Decimal("0.005")


def test_operator_reprotect_rejects_misaligned_qty(filters: SymbolFilters) -> None:
    ev = fsm.OperatorResolveReprotect(Decimal("0.000015"), Decimal("58000.00"), Decimal("63000.00"), filters)
    with pytest.raises(InvariantViolationError):
        fsm.transition(mismatch(filters), ev, T0 + 9)


@pytest.mark.parametrize(
    "stop,take",
    [("62000.00", "59000.00"), ("59000.00", "59000.00"), ("59000.005", "62000.00"), ("0", "62000.00")],
)
def test_protection_price_validation(filters: SymbolFilters, stop: str, take: str) -> None:
    with pytest.raises(InvariantViolationError):
        fsm.transition(filled(filters), fsm.ProtectionSubmitted(Decimal(stop), Decimal(take), filters), T0 + 2)


def test_filters_for_other_symbol_rejected(filters: SymbolFilters) -> None:
    other = replace(filters, symbol="ETHUSDT", base_asset="ETH")
    with pytest.raises(InvariantViolationError):
        fsm.transition(pending(), fsm.EntryResolved(fills=(make_fill("0.01"),), filters=other), T0 + 1)


@pytest.mark.parametrize(
    "builder,event",
    [
        (pending, fsm.ProtectionAcked()),
        (pending, fsm.ExitFilled()),
        (pending, fsm.OperatorResolveClosed()),
    ],
)
def test_invalid_transitions_from_pending(builder, event) -> None:
    with pytest.raises(InvalidTransitionError):
        fsm.transition(builder(), event, T0 + 1)


def test_invalid_transition_from_terminal(filters: SymbolFilters) -> None:
    closed = fsm.transition(protected(filters), fsm.ExitFilled(), T0 + 9)
    with pytest.raises(InvalidTransitionError):
        fsm.transition(closed, fsm.ProtectionAcked(), T0 + 10)


def test_double_entry_resolution_rejected(filters: SymbolFilters) -> None:
    with pytest.raises(InvalidTransitionError):
        fsm.transition(filled(filters), fsm.EntryResolved(fills=(make_fill("0.01"),), filters=filters), T0 + 5)


def test_corrupted_position_fails_closed(filters: SymbolFilters) -> None:
    p = filled(filters)
    tampered = replace(p, net_qty=Decimal("1.0"))  # hash not recomputed
    assert not tampered.verify_integrity()
    with pytest.raises(StateIntegrityError):
        fsm.transition(tampered, fsm.ProtectionSubmitted(Decimal("59000.00"), Decimal("62000.00"), filters), T0 + 2)


def test_unsealed_position_fails_integrity() -> None:
    assert not replace(pending(), state_hash="").verify_integrity()


def test_time_never_goes_backwards(filters: SymbolFilters) -> None:
    p = filled(filters)
    p2 = fsm.transition(p, fsm.ProtectionSubmitted(Decimal("59000.00"), Decimal("62000.00"), filters), T0 - 1000)
    assert p2.updated_at_ms == p.updated_at_ms


def test_hash_is_stable_over_decimal_text_roundtrip(filters: SymbolFilters) -> None:
    p = protected(filters)
    restored = replace(p, net_qty=Decimal(str(p.net_qty)), stop_price=Decimal(str(p.stop_price)))
    assert compute_state_hash(restored) == p.state_hash


@pytest.mark.parametrize(
    "changes",
    [
        {"state": S.FILLED, "net_qty": Decimal("0")},
        {"state": S.PENDING_BUY, "net_qty": Decimal("1")},
        {"state": S.PROTECTING, "net_qty": Decimal("1")},
        {"position_id": "0" * 32},
        {"version": 0},
        {"net_qty": 1.0},
        {"state_hash": "not-a-hash"},
    ],
)
def test_position_invariants(changes: dict) -> None:
    with pytest.raises(InvariantViolationError):
        replace(pending(), **changes)


def test_new_pending_rejects_bad_components() -> None:
    from tcore.domain.errors import InvalidIdentifierError

    with pytest.raises(InvalidIdentifierError):
        new_pending_position(STRATEGY, "btc", SIGNAL, T0)


def test_type_is_position() -> None:
    assert isinstance(pending(), Position)
    assert pending().symbol == SYMBOL


def test_operator_abandon_from_mismatch_only(filters: SymbolFilters) -> None:
    from tests.domain.conftest import mismatch as _mismatch

    out = fsm.transition(_mismatch(filters), fsm.OperatorResolveAbandoned(), T0 + 9)
    assert out.state is PositionState.ABANDONED and out.net_qty == 0
    with pytest.raises(InvalidTransitionError):
        fsm.transition(protected(filters), fsm.OperatorResolveAbandoned(), T0 + 9)
