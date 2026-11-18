"""Startup Reconcile Gate: pure classification (DB position x exchange snapshot) -> decision.

Order of checks (fail-closed first):
1. integrity of the stored position (state_hash)       -> STATE_CORRUPTION
2. our-prefixed open orders not belonging to position   -> ORPHAN_ORDER
3. per-state table
Orders without the "tcr_" prefix are manual and ignored. Base balance is
free+locked; a dedicated (sub)account is assumed, otherwise manual holdings
show up as GHOST_POSITION.
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from enum import Enum

from tcore.domain import ids
from tcore.domain.errors import InvariantViolationError
from tcore.domain.fsm import EntryAbandoned, EntryResolved, Event, ExitFilled, ProtectionAcked
from tcore.domain.model import Position, PositionState
from tcore.domain.quantize import Fill, SymbolFilters, is_dust, require_decimal

ENTRY_NOT_FOUND_LIMIT = 3

S = PositionState


class ReconcileAction(str, Enum):
    RUN = "RUN"
    RETRY_ENTRY_QUERY = "RETRY_ENTRY_QUERY"
    ADOPT_ENTRY_RESULT = "ADOPT_ENTRY_RESULT"
    ABANDON_ENTRY = "ABANDON_ENTRY"
    SUBMIT_PROTECTION = "SUBMIT_PROTECTION"
    ACK_PROTECTION = "ACK_PROTECTION"
    MARK_CLOSED = "MARK_CLOSED"
    RESUME_EMERGENCY_EXIT = "RESUME_EMERGENCY_EXIT"
    STATE_CORRUPTION = "STATE_CORRUPTION"
    ORPHAN_ORDER = "ORPHAN_ORDER"
    GHOST_POSITION = "GHOST_POSITION"
    PROTECTION_MISSING = "PROTECTION_MISSING"
    REQUIRES_OPERATOR = "REQUIRES_OPERATOR"


HALTING_ACTIONS = frozenset(
    {
        ReconcileAction.STATE_CORRUPTION,
        ReconcileAction.ORPHAN_ORDER,
        ReconcileAction.GHOST_POSITION,
        ReconcileAction.PROTECTION_MISSING,
        ReconcileAction.REQUIRES_OPERATOR,
    }
)


class EntryLookupStatus(str, Enum):
    NOT_QUERIED = "NOT_QUERIED"
    NOT_FOUND = "NOT_FOUND"
    STILL_OPEN = "STILL_OPEN"
    FINAL = "FINAL"  # FILLED / PARTIALLY_FILLED+EXPIRED / CANCELED / REJECTED; fills may be empty


@dataclass(frozen=True, slots=True)
class EntryLookup:
    status: EntryLookupStatus
    fills: tuple[Fill, ...] = ()

    def __post_init__(self) -> None:
        if not isinstance(self.status, EntryLookupStatus):
            raise InvariantViolationError("status must be EntryLookupStatus")
        if self.status is not EntryLookupStatus.FINAL and self.fills:
            raise InvariantViolationError("fills are only allowed for FINAL lookups")


@dataclass(frozen=True, slots=True)
class OpenOrderView:
    client_order_id: str


@dataclass(frozen=True, slots=True)
class SymbolSnapshot:
    symbol: str
    open_orders: tuple[OpenOrderView, ...]
    base_balance: Decimal  # free + locked
    reference_price: Decimal
    entry_lookup: EntryLookup = EntryLookup(EntryLookupStatus.NOT_QUERIED)

    def __post_init__(self) -> None:
        require_decimal("base_balance", self.base_balance, non_negative=True)
        require_decimal("reference_price", self.reference_price, positive=True)
        if not isinstance(self.open_orders, tuple):
            raise InvariantViolationError("open_orders must be a tuple")


@dataclass(frozen=True, slots=True)
class ReconcileDecision:
    action: ReconcileAction
    reason: str
    event: Event | None = None

    @property
    def halts(self) -> bool:
        return self.action in HALTING_ACTIONS


def expected_client_order_ids(position: Position) -> frozenset[str]:
    p = position
    result = {ids.client_order_id(p.strategy_id, p.symbol, p.signal_id, ids.Leg.ENTRY, 0)}
    for attempt in range(ids.MAX_ATTEMPT + 1):
        result.update(_oco_all(p, attempt))
        result.add(ids.client_order_id(p.strategy_id, p.symbol, p.signal_id, ids.Leg.EMERGENCY, attempt))
    return frozenset(result)


def _oco_all(p: Position, attempt: int) -> tuple[str, ...]:
    return ids.oco_client_order_ids(p.strategy_id, p.symbol, p.signal_id, attempt).all()


def _oco_open(position: Position, open_ids: frozenset[str]) -> bool:
    """Any OCO attempt (0 = original, 1..2 = operator re-protect) counts as protection."""
    return any(set(_oco_all(position, a)) & open_ids for a in range(ids.MAX_ATTEMPT + 1))


def _decide(action: ReconcileAction, reason: str, event: Event | None = None) -> ReconcileDecision:
    return ReconcileDecision(action=action, reason=reason, event=event)


def reconcile(
    position: Position | None,
    snapshot: SymbolSnapshot,
    filters: SymbolFilters,
    entry_not_found_count: int = 0,
) -> ReconcileDecision:
    """Classify one symbol. entry_not_found_count includes the current NOT_FOUND observation."""
    if filters.symbol != snapshot.symbol:
        raise InvariantViolationError("filters and snapshot are for different symbols")
    if isinstance(entry_not_found_count, bool) or not isinstance(entry_not_found_count, int) or entry_not_found_count < 0:
        raise InvariantViolationError("entry_not_found_count must be non-negative int")

    open_ids = frozenset(o.client_order_id for o in snapshot.open_orders)
    our_open = frozenset(cid for cid in open_ids if ids.is_our_order(cid))
    balance_is_dust = is_dust(snapshot.base_balance, snapshot.reference_price, filters)

    if position is not None:
        if position.symbol != snapshot.symbol:
            raise InvariantViolationError("position and snapshot are for different symbols")
        if not position.verify_integrity():
            return _decide(ReconcileAction.STATE_CORRUPTION, "state_hash mismatch")

    if position is None or not position.is_active:
        if our_open:
            return _decide(ReconcileAction.ORPHAN_ORDER, f"our open orders without active position: {sorted(our_open)}")
        if not balance_is_dust:
            return _decide(ReconcileAction.GHOST_POSITION, f"base balance {snapshot.base_balance} without active position")
        return _decide(ReconcileAction.RUN, "no active position, nothing on exchange")

    unknown = our_open - expected_client_order_ids(position)
    if unknown:
        return _decide(ReconcileAction.ORPHAN_ORDER, f"unexpected own orders: {sorted(unknown)}")

    oco_open = _oco_open(position, open_ids)
    state = position.state

    if state is S.PENDING_BUY:
        lookup = snapshot.entry_lookup
        if lookup.status in (EntryLookupStatus.NOT_QUERIED, EntryLookupStatus.STILL_OPEN):
            return _decide(ReconcileAction.RETRY_ENTRY_QUERY, f"entry lookup is {lookup.status.value}")
        if lookup.status is EntryLookupStatus.NOT_FOUND:
            if entry_not_found_count >= ENTRY_NOT_FOUND_LIMIT:
                return _decide(
                    ReconcileAction.ABANDON_ENTRY,
                    f"entry not found {entry_not_found_count} times",
                    EntryAbandoned(reason="ENTRY_NOT_FOUND"),
                )
            return _decide(ReconcileAction.RETRY_ENTRY_QUERY, f"entry not found ({entry_not_found_count})")
        return _decide(
            ReconcileAction.ADOPT_ENTRY_RESULT,
            "entry is final on exchange",
            EntryResolved(fills=lookup.fills, filters=filters),
        )

    if state is S.FILLED:
        if oco_open:
            return _decide(ReconcileAction.REQUIRES_OPERATOR, "OCO open while journal says not yet submitted")
        if balance_is_dust:
            return _decide(ReconcileAction.REQUIRES_OPERATOR, "filled position but no balance on exchange")
        return _decide(ReconcileAction.SUBMIT_PROTECTION, "filled and unprotected")

    if state is S.PROTECTING:
        if oco_open:
            return _decide(ReconcileAction.ACK_PROTECTION, "OCO found open", ProtectionAcked())
        if balance_is_dust:
            return _decide(ReconcileAction.MARK_CLOSED, "OCO absent and balance gone", ExitFilled())
        return _decide(ReconcileAction.SUBMIT_PROTECTION, "OCO absent, resubmit with same ids")

    if state is S.PROTECTED_SL_TP:
        if oco_open:
            return _decide(ReconcileAction.RUN, "protected and OCO open")
        if balance_is_dust:
            return _decide(ReconcileAction.MARK_CLOSED, "OCO executed", ExitFilled())
        return _decide(ReconcileAction.PROTECTION_MISSING, "OCO missing while balance present")

    if state is S.EMERGENCY_EXIT:
        if balance_is_dust:
            return _decide(ReconcileAction.MARK_CLOSED, "emergency exit completed", ExitFilled())
        return _decide(ReconcileAction.RESUME_EMERGENCY_EXIT, "balance still present")

    if state is S.RECONCILE_MISMATCH:
        return _decide(ReconcileAction.REQUIRES_OPERATOR, "position awaits operator resolution")

    raise InvariantViolationError(f"unhandled state {state.value}")
