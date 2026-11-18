"""Risk: trading on top of ghost/orphan state after restart. Every row of the ADR-1 table."""

from __future__ import annotations

from dataclasses import replace
from decimal import Decimal

import pytest

from tcore.domain import fsm, ids
from tcore.domain.errors import InvariantViolationError
from tcore.domain.model import Position
from tcore.domain.quantize import SymbolFilters
from tcore.domain.reconcile import (
    ENTRY_NOT_FOUND_LIMIT,
    EntryLookup,
    EntryLookupStatus,
    OpenOrderView,
    ReconcileAction,
    SymbolSnapshot,
    expected_client_order_ids,
    reconcile,
)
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

A = ReconcileAction
PRICE = Decimal("60000")
DUST_BAL = Decimal("0.00001")  # 0.6 USDT < min_notional 5
REAL_BAL = Decimal("0.01")


def snap(balance: Decimal = Decimal("0"), orders: tuple[str, ...] = (), lookup: EntryLookup | None = None) -> SymbolSnapshot:
    return SymbolSnapshot(
        symbol=SYMBOL,
        open_orders=tuple(OpenOrderView(c) for c in orders),
        base_balance=balance,
        reference_price=PRICE,
        entry_lookup=lookup or EntryLookup(EntryLookupStatus.NOT_QUERIED),
    )


def oco_tp() -> str:
    return ids.oco_client_order_ids(STRATEGY, SYMBOL, SIGNAL, 0).take_profit_id


# --- no active position -------------------------------------------------------


def test_clean_start_runs(filters: SymbolFilters) -> None:
    d = reconcile(None, snap(), filters)
    assert d.action is A.RUN and not d.halts


def test_dust_balance_without_position_runs(filters: SymbolFilters) -> None:
    assert reconcile(None, snap(DUST_BAL), filters).action is A.RUN


def test_manual_orders_are_ignored(filters: SymbolFilters) -> None:
    assert reconcile(None, snap(orders=("web_manual_1",)), filters).action is A.RUN


def test_orphan_order(filters: SymbolFilters) -> None:
    other = ids.client_order_id(STRATEGY, SYMBOL, "sig-other", ids.Leg.ENTRY, 0)
    d = reconcile(None, snap(orders=(other,)), filters)
    assert d.action is A.ORPHAN_ORDER and d.halts


def test_ghost_position(filters: SymbolFilters) -> None:
    d = reconcile(None, snap(REAL_BAL), filters)
    assert d.action is A.GHOST_POSITION and d.halts


def test_terminal_position_treated_as_none(filters: SymbolFilters) -> None:
    closed = fsm.transition(protected(filters), fsm.ExitFilled(), T0 + 9)
    assert reconcile(closed, snap(REAL_BAL), filters).action is A.GHOST_POSITION
    assert reconcile(closed, snap(), filters).action is A.RUN


# --- integrity and orphans with active position ------------------------------


def test_state_corruption_checked_first(filters: SymbolFilters) -> None:
    tampered = replace(protected(filters), net_qty=Decimal("5"))
    d = reconcile(tampered, snap(REAL_BAL, orders=(oco_tp(),)), filters)
    assert d.action is A.STATE_CORRUPTION and d.halts


def test_unexpected_own_order_with_active_position(filters: SymbolFilters) -> None:
    other = ids.client_order_id(STRATEGY, SYMBOL, "sig-other", ids.Leg.ENTRY, 0)
    d = reconcile(protected(filters), snap(REAL_BAL, orders=(oco_tp(), other)), filters)
    assert d.action is A.ORPHAN_ORDER


def test_expected_ids_cover_all_legs(filters: SymbolFilters) -> None:
    exp = expected_client_order_ids(pending())
    # entry + 3 ids per OCO attempt (original + operator re-protects) + one per emergency attempt
    assert len(exp) == 1 + 3 * (ids.MAX_ATTEMPT + 1) + (ids.MAX_ATTEMPT + 1)


# --- PENDING_BUY ---------------------------------------------------------------


@pytest.mark.parametrize("status", [EntryLookupStatus.NOT_QUERIED, EntryLookupStatus.STILL_OPEN])
def test_pending_requires_query(filters: SymbolFilters, status: EntryLookupStatus) -> None:
    d = reconcile(pending(), snap(lookup=EntryLookup(status)), filters)
    assert d.action is A.RETRY_ENTRY_QUERY and not d.halts


def test_pending_not_found_retries_below_limit(filters: SymbolFilters) -> None:
    lk = EntryLookup(EntryLookupStatus.NOT_FOUND)
    d = reconcile(pending(), snap(lookup=lk), filters, entry_not_found_count=ENTRY_NOT_FOUND_LIMIT - 1)
    assert d.action is A.RETRY_ENTRY_QUERY


def test_pending_not_found_abandons_at_limit(filters: SymbolFilters) -> None:
    lk = EntryLookup(EntryLookupStatus.NOT_FOUND)
    d = reconcile(pending(), snap(lookup=lk), filters, entry_not_found_count=ENTRY_NOT_FOUND_LIMIT)
    assert d.action is A.ABANDON_ENTRY
    assert fsm.transition(pending(), d.event, T0 + 1).state.value == "ABANDONED"


def test_pending_final_fill_is_adopted_through_fsm(filters: SymbolFilters) -> None:
    lk = EntryLookup(EntryLookupStatus.FINAL, (make_fill("0.01", commission="0.00001", asset="BTC"),))
    d = reconcile(pending(), snap(REAL_BAL, lookup=lk), filters)
    assert d.action is A.ADOPT_ENTRY_RESULT
    p = fsm.transition(pending(), d.event, T0 + 1)
    assert p.state.value == "FILLED" and p.net_qty == Decimal("0.00999")


def test_pending_final_zero_fill_adopted_as_abandoned(filters: SymbolFilters) -> None:
    d = reconcile(pending(), snap(lookup=EntryLookup(EntryLookupStatus.FINAL)), filters)
    assert fsm.transition(pending(), d.event, T0 + 1).state.value == "ABANDONED"


def test_lookup_rejects_fills_on_non_final() -> None:
    with pytest.raises(InvariantViolationError):
        EntryLookup(EntryLookupStatus.NOT_FOUND, (make_fill("0.01"),))


# --- FILLED / PROTECTING / PROTECTED ----------------------------------------------


def test_filled_unprotected_submits_protection(filters: SymbolFilters) -> None:
    assert reconcile(filled(filters), snap(REAL_BAL), filters).action is A.SUBMIT_PROTECTION


def test_filled_without_balance_requires_operator(filters: SymbolFilters) -> None:
    d = reconcile(filled(filters), snap(), filters)
    assert d.action is A.REQUIRES_OPERATOR and d.halts


def test_filled_with_oco_open_requires_operator(filters: SymbolFilters) -> None:
    assert reconcile(filled(filters), snap(REAL_BAL, orders=(oco_tp(),)), filters).action is A.REQUIRES_OPERATOR


def test_protecting_with_oco_open_acks(filters: SymbolFilters) -> None:
    d = reconcile(protecting(filters), snap(REAL_BAL, orders=(oco_tp(),)), filters)
    assert d.action is A.ACK_PROTECTION
    assert fsm.transition(protecting(filters), d.event, T0 + 5).state.value == "PROTECTED_SL_TP"


def test_protecting_without_oco_resubmits(filters: SymbolFilters) -> None:
    assert reconcile(protecting(filters), snap(REAL_BAL), filters).action is A.SUBMIT_PROTECTION


def test_protecting_without_oco_and_balance_closes(filters: SymbolFilters) -> None:
    d = reconcile(protecting(filters), snap(DUST_BAL), filters)
    assert d.action is A.MARK_CLOSED


def test_protected_with_oco_runs(filters: SymbolFilters) -> None:
    assert reconcile(protected(filters), snap(REAL_BAL, orders=(oco_tp(),)), filters).action is A.RUN


def test_protected_oco_executed_closes(filters: SymbolFilters) -> None:
    d = reconcile(protected(filters), snap(), filters)
    assert d.action is A.MARK_CLOSED
    assert fsm.transition(protected(filters), d.event, T0 + 9).state.value == "CLOSED"


def test_protected_oco_missing_with_balance_halts(filters: SymbolFilters) -> None:
    d = reconcile(protected(filters), snap(REAL_BAL), filters)
    assert d.action is A.PROTECTION_MISSING and d.halts


# --- EMERGENCY / MISMATCH --------------------------------------------------------


def test_emergency_with_balance_resumes(filters: SymbolFilters) -> None:
    assert reconcile(emergency(filters), snap(REAL_BAL), filters).action is A.RESUME_EMERGENCY_EXIT


def test_emergency_completed_closes(filters: SymbolFilters) -> None:
    assert reconcile(emergency(filters), snap(DUST_BAL), filters).action is A.MARK_CLOSED


def test_mismatch_requires_operator(filters: SymbolFilters) -> None:
    d = reconcile(mismatch(filters), snap(REAL_BAL), filters)
    assert d.action is A.REQUIRES_OPERATOR and d.halts


# --- argument validation ------------------------------------------------------


def test_symbol_mismatch_rejected(filters: SymbolFilters) -> None:
    eth = replace(filters, symbol="ETHUSDT", base_asset="ETH")
    with pytest.raises(InvariantViolationError):
        reconcile(None, snap(), eth)


def test_negative_not_found_count_rejected(filters: SymbolFilters) -> None:
    with pytest.raises(InvariantViolationError):
        reconcile(pending(), snap(), filters, entry_not_found_count=-1)


def test_type_check() -> None:
    assert isinstance(pending(), Position)


def test_reprotect_attempt_oco_counts_as_protection(filters: SymbolFilters) -> None:
    p = protected(filters)
    oco1 = ids.oco_client_order_ids(p.strategy_id, p.symbol, p.signal_id, 1)
    snap = SymbolSnapshot(
        p.symbol, (OpenOrderView(oco1.take_profit_id), OpenOrderView(oco1.stop_loss_id)), Decimal("0.01"), Decimal("60000")
    )
    assert reconcile(p, snap, filters).action is ReconcileAction.RUN
