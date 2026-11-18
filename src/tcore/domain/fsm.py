"""Position FSM. transition() is pure: (position, event, now_ms) -> new position."""

from __future__ import annotations

from dataclasses import dataclass, replace
from decimal import Decimal
from typing import Any

from tcore.domain.errors import InvalidTransitionError, InvariantViolationError, StateIntegrityError
from tcore.domain.model import Position, PositionState, seal
from tcore.domain.quantize import (
    Fill,
    SymbolFilters,
    average_fill_price,
    is_aligned,
    is_dust,
    net_qty_from_fills,
    require_decimal,
)

S = PositionState


@dataclass(frozen=True, slots=True)
class EntryResolved:
    """Final result of the IOC entry order. Empty fills means nothing executed."""

    fills: tuple[Fill, ...]
    filters: SymbolFilters

    def __post_init__(self) -> None:
        if not isinstance(self.fills, tuple) or not all(isinstance(f, Fill) for f in self.fills):
            raise InvariantViolationError("fills must be a tuple of Fill")


@dataclass(frozen=True, slots=True)
class EntryAbandoned:
    reason: str


@dataclass(frozen=True, slots=True)
class ProtectionSubmitted:
    stop_price: Decimal
    take_price: Decimal
    filters: SymbolFilters


@dataclass(frozen=True, slots=True)
class ProtectionAcked:
    pass


@dataclass(frozen=True, slots=True)
class ProtectionRejected:
    reason: str


@dataclass(frozen=True, slots=True)
class ExitFilled:
    pass


@dataclass(frozen=True, slots=True)
class EmergencyAttemptsExhausted:
    pass


@dataclass(frozen=True, slots=True)
class ProtectionMissing:
    pass


@dataclass(frozen=True, slots=True)
class OperatorResolveClosed:
    pass


@dataclass(frozen=True, slots=True)
class OperatorResolveAbandoned:
    """Operator asserts the position never held exposure (nothing was bought)."""


@dataclass(frozen=True, slots=True)
class OperatorResolveReprotect:
    net_qty: Decimal
    stop_price: Decimal
    take_price: Decimal
    filters: SymbolFilters


Event = (
    EntryResolved
    | EntryAbandoned
    | ProtectionSubmitted
    | ProtectionAcked
    | ProtectionRejected
    | ExitFilled
    | EmergencyAttemptsExhausted
    | ProtectionMissing
    | OperatorResolveClosed
    | OperatorResolveAbandoned
    | OperatorResolveReprotect
)


def _check_filters(position: Position, filters: SymbolFilters) -> None:
    if filters.symbol != position.symbol:
        raise InvariantViolationError(f"filters for {filters.symbol} applied to {position.symbol}")


def _validate_prices(stop: Decimal, take: Decimal, filters: SymbolFilters) -> None:
    require_decimal("stop_price", stop, positive=True)
    require_decimal("take_price", take, positive=True)
    if stop >= take:
        raise InvariantViolationError("stop_price must be < take_price")
    if not is_aligned(stop, filters.tick_size) or not is_aligned(take, filters.tick_size):
        raise InvariantViolationError(f"prices must be aligned to tick_size {filters.tick_size}")


def _reject(position: Position, event: object) -> InvalidTransitionError:
    return InvalidTransitionError(position.state.value, type(event).__name__)


def _apply(position: Position, event: object) -> dict[str, Any]:
    state = position.state
    match event:
        case EntryResolved(fills=fills, filters=filters) if state is S.PENDING_BUY:
            _check_filters(position, filters)
            if not fills:
                return {"state": S.ABANDONED, "net_qty": Decimal(0)}
            net = net_qty_from_fills(fills, filters)
            if is_dust(net, average_fill_price(fills), filters):
                return {"state": S.DUST, "net_qty": net}
            return {"state": S.FILLED, "net_qty": net}
        case EntryAbandoned() if state is S.PENDING_BUY:
            return {"state": S.ABANDONED}
        case ProtectionSubmitted(stop_price=stop, take_price=take, filters=filters) if state is S.FILLED:
            _check_filters(position, filters)
            _validate_prices(stop, take, filters)
            return {"state": S.PROTECTING, "stop_price": stop, "take_price": take}
        case ProtectionAcked() if state is S.PROTECTING:
            return {"state": S.PROTECTED_SL_TP}
        case ProtectionRejected() if state is S.PROTECTING:
            return {"state": S.EMERGENCY_EXIT}
        case ExitFilled() if state in (S.PROTECTING, S.PROTECTED_SL_TP, S.EMERGENCY_EXIT):
            return {"state": S.CLOSED, "net_qty": Decimal(0)}
        case EmergencyAttemptsExhausted() if state is S.EMERGENCY_EXIT:
            return {"state": S.RECONCILE_MISMATCH}
        case ProtectionMissing() if state is S.PROTECTED_SL_TP:
            return {"state": S.RECONCILE_MISMATCH}
        case OperatorResolveClosed() if state is S.RECONCILE_MISMATCH:
            return {"state": S.CLOSED, "net_qty": Decimal(0)}
        case OperatorResolveAbandoned() if state is S.RECONCILE_MISMATCH:
            return {"state": S.ABANDONED, "net_qty": Decimal(0)}
        case OperatorResolveReprotect(net_qty=net, stop_price=stop, take_price=take, filters=filters) if (
            state is S.RECONCILE_MISMATCH
        ):
            _check_filters(position, filters)
            require_decimal("net_qty", net, positive=True)
            if not is_aligned(net, filters.step_size):
                raise InvariantViolationError(f"net_qty must be aligned to step_size {filters.step_size}")
            _validate_prices(stop, take, filters)
            if is_dust(net, stop, filters):
                raise InvariantViolationError("cannot re-protect dust quantity")
            return {"state": S.PROTECTING, "net_qty": net, "stop_price": stop, "take_price": take}
        case _:
            raise _reject(position, event)


def transition(position: Position, event: Event, now_ms: int) -> Position:
    """Apply event. Fail-closed on corrupted input. Never moves time backwards."""
    if not position.verify_integrity():
        raise StateIntegrityError(f"position {position.position_id} failed integrity check")
    if isinstance(now_ms, bool) or not isinstance(now_ms, int) or now_ms < 0:
        raise InvariantViolationError(f"now_ms must be non-negative int, got {now_ms!r}")
    changes = _apply(position, event)
    draft = replace(
        position,
        **changes,
        version=position.version + 1,
        updated_at_ms=max(now_ms, position.updated_at_ms),
        state_hash="",
    )
    return seal(draft)
