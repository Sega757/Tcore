"""Position aggregate with self-contained integrity hash.

state_hash = sha256(canonical_json(position_id, strategy_id, symbol, signal_id,
state, net_qty, stop_price, take_price, version)).
It detects application-level corruption; it is NOT a security control (anyone
who can write the DB can recompute it).
"""

from __future__ import annotations

import hashlib
import hmac
import json
import re
from dataclasses import dataclass, replace
from decimal import Decimal
from enum import Enum

from tcore.domain import ids
from tcore.domain.errors import InvariantViolationError
from tcore.domain.quantize import require_decimal

_HASH_RE = re.compile(r"^[0-9a-f]{64}$")


class PositionState(str, Enum):
    PENDING_BUY = "PENDING_BUY"
    FILLED = "FILLED"
    PROTECTING = "PROTECTING"
    PROTECTED_SL_TP = "PROTECTED_SL_TP"
    EMERGENCY_EXIT = "EMERGENCY_EXIT"
    CLOSED = "CLOSED"
    ABANDONED = "ABANDONED"
    DUST = "DUST"
    RECONCILE_MISMATCH = "RECONCILE_MISMATCH"


TERMINAL_STATES = frozenset({PositionState.CLOSED, PositionState.ABANDONED, PositionState.DUST})
ZERO_QTY_STATES = frozenset({PositionState.PENDING_BUY, PositionState.CLOSED, PositionState.ABANDONED})
POSITIVE_QTY_STATES = frozenset(
    {
        PositionState.FILLED,
        PositionState.PROTECTING,
        PositionState.PROTECTED_SL_TP,
        PositionState.EMERGENCY_EXIT,
    }
)
PRICED_STATES = frozenset({PositionState.PROTECTING, PositionState.PROTECTED_SL_TP})


def _check_int(name: str, value: object, minimum: int) -> None:
    if isinstance(value, bool) or not isinstance(value, int):
        raise InvariantViolationError(f"{name} must be int, got {type(value).__name__}")
    if value < minimum:
        raise InvariantViolationError(f"{name} must be >= {minimum}, got {value}")


@dataclass(frozen=True, slots=True)
class Position:
    position_id: str
    strategy_id: str
    symbol: str
    signal_id: str
    state: PositionState
    net_qty: Decimal
    stop_price: Decimal | None
    take_price: Decimal | None
    version: int
    created_at_ms: int
    updated_at_ms: int
    state_hash: str

    def __post_init__(self) -> None:
        expected_id = ids.position_id(self.strategy_id, self.symbol, self.signal_id)
        if self.position_id != expected_id:
            raise InvariantViolationError("position_id does not match (strategy_id, symbol, signal_id)")
        if not isinstance(self.state, PositionState):
            raise InvariantViolationError(f"state must be PositionState, got {self.state!r}")
        require_decimal("net_qty", self.net_qty, non_negative=True)
        if self.stop_price is not None:
            require_decimal("stop_price", self.stop_price, positive=True)
        if self.take_price is not None:
            require_decimal("take_price", self.take_price, positive=True)
        if self.stop_price is not None and self.take_price is not None and self.stop_price >= self.take_price:
            raise InvariantViolationError("stop_price must be < take_price for a long position")
        if self.state in ZERO_QTY_STATES and self.net_qty != 0:
            raise InvariantViolationError(f"{self.state.value} requires net_qty == 0")
        if self.state in POSITIVE_QTY_STATES and self.net_qty <= 0:
            raise InvariantViolationError(f"{self.state.value} requires net_qty > 0")
        if self.state in PRICED_STATES and (self.stop_price is None or self.take_price is None):
            raise InvariantViolationError(f"{self.state.value} requires stop_price and take_price")
        _check_int("version", self.version, 1)
        _check_int("created_at_ms", self.created_at_ms, 0)
        _check_int("updated_at_ms", self.updated_at_ms, 0)
        if self.updated_at_ms < self.created_at_ms:
            raise InvariantViolationError("updated_at_ms < created_at_ms")
        if not isinstance(self.state_hash, str) or not (self.state_hash == "" or _HASH_RE.fullmatch(self.state_hash)):
            raise InvariantViolationError("state_hash must be empty (unsealed) or 64 lowercase hex chars")

    @property
    def is_active(self) -> bool:
        return self.state not in TERMINAL_STATES

    def verify_integrity(self) -> bool:
        if not self.state_hash:
            return False
        return hmac.compare_digest(self.state_hash, compute_state_hash(self))


def _dec(value: Decimal | None) -> str | None:
    return None if value is None else str(value)


def compute_state_hash(position: Position) -> str:
    payload = {
        "position_id": position.position_id,
        "strategy_id": position.strategy_id,
        "symbol": position.symbol,
        "signal_id": position.signal_id,
        "state": position.state.value,
        "net_qty": _dec(position.net_qty),
        "stop_price": _dec(position.stop_price),
        "take_price": _dec(position.take_price),
        "version": position.version,
    }
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def seal(position: Position) -> Position:
    """Return a copy whose state_hash matches its domain fields."""
    return replace(position, state_hash=compute_state_hash(position))


def new_pending_position(strategy_id: str, symbol: str, signal_id: str, now_ms: int) -> Position:
    _check_int("now_ms", now_ms, 0)
    draft = Position(
        position_id=ids.position_id(strategy_id, symbol, signal_id),
        strategy_id=strategy_id,
        symbol=symbol,
        signal_id=signal_id,
        state=PositionState.PENDING_BUY,
        net_qty=Decimal(0),
        stop_price=None,
        take_price=None,
        version=1,
        created_at_ms=now_ms,
        updated_at_ms=now_ms,
        state_hash="",
    )
    return seal(draft)
