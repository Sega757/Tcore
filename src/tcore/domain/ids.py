"""Deterministic identifiers.

client_order_id = "tcr_" + uuid5(NS, key).hex  -> exactly 36 chars, matches the
Binance pattern ^[a-zA-Z0-9-_]{1,36}$ and carries a fixed prefix so reconcile
can tell our orders from manual ones.

Key components are restricted to [A-Za-z0-9_-], so the ':' separator can never
appear inside a component and keys are unambiguous.
"""

from __future__ import annotations

import re
import uuid
from dataclasses import dataclass
from enum import Enum

from tcore.domain.errors import InvalidIdentifierError

CLIENT_ORDER_ID_PREFIX = "tcr_"
CLIENT_ORDER_ID_LENGTH = 36
MAX_ATTEMPT = 2

_NAMESPACE = uuid.uuid5(uuid.NAMESPACE_URL, "tcore://client-order-id/v1")
_TOKEN_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
_SYMBOL_RE = re.compile(r"^[A-Z0-9]{2,20}$")
_OUR_ID_RE = re.compile(r"^tcr_[0-9a-f]{32}$")


class Leg(str, Enum):
    ENTRY = "ENTRY"
    PROTECT_OCO = "PROTECT_OCO"
    EMERGENCY = "EMERGENCY"


class OcoPart(str, Enum):
    TAKE_PROFIT = "TP"
    STOP_LOSS = "SL"


@dataclass(frozen=True, slots=True)
class OcoClientOrderIds:
    list_id: str
    take_profit_id: str
    stop_loss_id: str

    def all(self) -> tuple[str, str, str]:
        return (self.list_id, self.take_profit_id, self.stop_loss_id)


def validate_components(strategy_id: str, symbol: str, signal_id: str) -> None:
    if not isinstance(strategy_id, str) or not _TOKEN_RE.fullmatch(strategy_id):
        raise InvalidIdentifierError(f"strategy_id {strategy_id!r} must match {_TOKEN_RE.pattern}")
    if not isinstance(symbol, str) or not _SYMBOL_RE.fullmatch(symbol):
        raise InvalidIdentifierError(f"symbol {symbol!r} must match {_SYMBOL_RE.pattern}")
    if not isinstance(signal_id, str) or not _TOKEN_RE.fullmatch(signal_id):
        raise InvalidIdentifierError(f"signal_id {signal_id!r} must match {_TOKEN_RE.pattern}")


def _validate_attempt(attempt: int) -> None:
    if isinstance(attempt, bool) or not isinstance(attempt, int):
        raise InvalidIdentifierError(f"attempt must be int, got {type(attempt).__name__}")
    if not 0 <= attempt <= MAX_ATTEMPT:
        raise InvalidIdentifierError(f"attempt {attempt} outside [0, {MAX_ATTEMPT}]")


def _derive(key: str) -> str:
    cid = CLIENT_ORDER_ID_PREFIX + uuid.uuid5(_NAMESPACE, key).hex
    if len(cid) != CLIENT_ORDER_ID_LENGTH:
        raise InvalidIdentifierError(f"derived id has length {len(cid)}")
    return cid


def position_id(strategy_id: str, symbol: str, signal_id: str) -> str:
    """32-char hex id of a position: uuid5 over (strategy, symbol, signal)."""
    validate_components(strategy_id, symbol, signal_id)
    return uuid.uuid5(_NAMESPACE, f"POSITION:{strategy_id}:{symbol}:{signal_id}").hex


def client_order_id(strategy_id: str, symbol: str, signal_id: str, leg: Leg, attempt: int) -> str:
    """For Leg.PROTECT_OCO this returns the OCO listClientOrderId."""
    validate_components(strategy_id, symbol, signal_id)
    if not isinstance(leg, Leg):
        raise InvalidIdentifierError(f"leg must be Leg, got {leg!r}")
    _validate_attempt(attempt)
    return _derive(f"{strategy_id}:{symbol}:{signal_id}:{leg.value}:{attempt}")


def oco_client_order_ids(strategy_id: str, symbol: str, signal_id: str, attempt: int) -> OcoClientOrderIds:
    """Binance OCO needs three ids: the list id and one per leg."""
    list_id = client_order_id(strategy_id, symbol, signal_id, Leg.PROTECT_OCO, attempt)
    tp = _derive(f"{strategy_id}:{symbol}:{signal_id}:{Leg.PROTECT_OCO.value}.{OcoPart.TAKE_PROFIT.value}:{attempt}")
    sl = _derive(f"{strategy_id}:{symbol}:{signal_id}:{Leg.PROTECT_OCO.value}.{OcoPart.STOP_LOSS.value}:{attempt}")
    return OcoClientOrderIds(list_id=list_id, take_profit_id=tp, stop_loss_id=sl)


def is_our_order(client_order_id_value: str) -> bool:
    return isinstance(client_order_id_value, str) and _OUR_ID_RE.fullmatch(client_order_id_value) is not None
