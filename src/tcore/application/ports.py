"""Ports owned by the application layer: storage, clock, exchange, alerts, params,
signals and the risk DTOs (reservation, limits, decisions).

Journal/audit records are application DTOs: they describe persistence facts,
not domain invariants.
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from dataclasses import dataclass
from decimal import Decimal
from enum import Enum
from typing import Any, Protocol, runtime_checkable

from tcore.domain import ids, timing
from tcore.domain.errors import InvariantViolationError
from tcore.domain.model import Position
from tcore.domain.quantize import Fill, SymbolFilters, require_decimal

_REJECT_CODE_RE = re.compile(r"^[A-Z][A-Z0-9_]{1,63}$")


class OrderStatus(str, Enum):
    INTENT = "INTENT"
    ACKED = "ACKED"
    UNKNOWN = "UNKNOWN"
    FILLED = "FILLED"
    PARTIALLY_FILLED = "PARTIALLY_FILLED"
    CANCELED = "CANCELED"
    EXPIRED = "EXPIRED"
    REJECTED = "REJECTED"
    NOT_FOUND = "NOT_FOUND"


class AuditSource(str, Enum):
    STRATEGY = "STRATEGY"
    AI_PROPOSAL = "AI_PROPOSAL"
    OPERATOR = "OPERATOR"
    RECONCILE = "RECONCILE"


def _check_ms(name: str, value: object) -> None:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise InvariantViolationError(f"{name} must be non-negative int")


def _check_json(name: str, value: object) -> None:
    if not isinstance(value, str):
        raise InvariantViolationError(f"{name} must be str")
    try:
        json.loads(value)
    except json.JSONDecodeError as exc:
        raise InvariantViolationError(f"{name} is not valid JSON: {exc.msg}") from exc


@dataclass(frozen=True, slots=True)
class OrderIntent:
    """Write-ahead record committed before the order is sent to the exchange."""

    client_order_id: str
    position_id: str
    leg: ids.Leg
    attempt: int
    request_json: str
    created_at_ms: int

    def __post_init__(self) -> None:
        if not ids.is_our_order(self.client_order_id):
            raise InvariantViolationError(f"client_order_id {self.client_order_id!r} is not ours")
        if not isinstance(self.leg, ids.Leg):
            raise InvariantViolationError("leg must be Leg")
        if isinstance(self.attempt, bool) or not isinstance(self.attempt, int) or not 0 <= self.attempt <= ids.MAX_ATTEMPT:
            raise InvariantViolationError("attempt out of range")
        _check_json("request_json", self.request_json)
        _check_ms("created_at_ms", self.created_at_ms)


@dataclass(frozen=True, slots=True)
class OrderJournalEntry:
    client_order_id: str
    position_id: str
    leg: ids.Leg
    attempt: int
    status: OrderStatus
    request_json: str
    exchange_order_id: str | None
    executed_qty: Decimal
    error_code: int | None
    created_at_ms: int
    updated_at_ms: int


@dataclass(frozen=True, slots=True)
class OrderStatusUpdate:
    client_order_id: str
    status: OrderStatus
    exchange_order_id: str | None
    executed_qty: Decimal
    error_code: int | None
    updated_at_ms: int

    def __post_init__(self) -> None:
        if not isinstance(self.status, OrderStatus) or self.status is OrderStatus.INTENT:
            raise InvariantViolationError("status update must be a non-INTENT OrderStatus")
        require_decimal("executed_qty", self.executed_qty, non_negative=True)
        if self.error_code is not None and (isinstance(self.error_code, bool) or not isinstance(self.error_code, int)):
            raise InvariantViolationError("error_code must be int or None")
        _check_ms("updated_at_ms", self.updated_at_ms)


@dataclass(frozen=True, slots=True)
class AuditRecord:
    ts_ms: int
    source: AuditSource
    payload_json: str
    guardrails_passed: bool
    reject_code: str | None

    def __post_init__(self) -> None:
        _check_ms("ts_ms", self.ts_ms)
        if not isinstance(self.source, AuditSource):
            raise InvariantViolationError("source must be AuditSource")
        _check_json("payload_json", self.payload_json)
        if not isinstance(self.guardrails_passed, bool):
            raise InvariantViolationError("guardrails_passed must be bool")
        if self.guardrails_passed and self.reject_code is not None:
            raise InvariantViolationError("passed decision cannot carry reject_code")
        if not self.guardrails_passed and (
            not isinstance(self.reject_code, str) or not _REJECT_CODE_RE.fullmatch(self.reject_code)
        ):
            raise InvariantViolationError("rejected decision requires reject_code like HARDWARE_REJECT")


@runtime_checkable
class ClockPort(Protocol):
    def now_ms(self) -> int:
        """Wall-clock epoch milliseconds: exchange timestamps, audit rows, config."""
        ...

    def monotonic_ms(self) -> int:
        """Monotonic milliseconds: elapsed-time decisions (tick freshness, rate-limit pauses).

        Never mixed with now_ms(): a wall-clock jump must not un-stale a tick or cut a pause.
        """
        ...

    async def sleep_ms(self, ms: int) -> None: ...


@runtime_checkable
class RateBudgetPort(Protocol):
    """Read-only view of observed exchange rate-budget counters (TCORE-AUD-1.2).

    Implemented by the REST client's RateLimitBudget; the coordinator consults it to
    degrade entries BEFORE a 429 arrives.
    """

    def should_degrade(self, now_monotonic_ms: int) -> bool: ...


class AlertSeverity(str, Enum):
    INFO = "INFO"
    WARNING = "WARNING"
    CRITICAL = "CRITICAL"


@runtime_checkable
class AlertPort(Protocol):
    async def alert(self, severity: AlertSeverity, code: str, message: str) -> None: ...


@dataclass(frozen=True, slots=True)
class RiskParams:
    """Validated strategy/risk parameters (already inside bounds and hardware envelopes)."""

    max_order_notional: Decimal
    stop_loss_pct: Decimal
    take_profit_pct: Decimal
    max_slippage_bps: Decimal
    max_tick_age_ms: Decimal

    def __post_init__(self) -> None:
        for name in ("max_order_notional", "stop_loss_pct", "take_profit_pct", "max_slippage_bps", "max_tick_age_ms"):
            require_decimal(name, getattr(self, name), positive=True)

    def as_json(self) -> str:
        return json.dumps(
            {
                k: str(getattr(self, k))
                for k in ("max_order_notional", "stop_loss_pct", "take_profit_pct", "max_slippage_bps", "max_tick_age_ms")
            },
            sort_keys=True,
            separators=(",", ":"),
        )


@runtime_checkable
class ParamGatePort(Protocol):
    """Validates a raw parameter proposal (strategy/AI). Raises ParamRejectedError."""

    def check(self, raw: Mapping[str, Any]) -> RiskParams: ...


@dataclass(frozen=True, slots=True)
class RiskReservation:
    """Write-ahead risk reservation (TCORE-AUD-1.1): committed in the SAME SQLite
    transaction as insert_position_with_intent, never as a separate step."""

    position_id: str
    quote_asset: str
    notional_quote: Decimal
    reserved_at_ms: int

    def __post_init__(self) -> None:
        if not isinstance(self.position_id, str) or not self.position_id:
            raise InvariantViolationError("position_id must be a non-empty str")
        if not isinstance(self.quote_asset, str) or not self.quote_asset:
            raise InvariantViolationError("quote_asset must be a non-empty str")
        require_decimal("notional_quote", self.notional_quote, positive=True)
        _check_ms("reserved_at_ms", self.reserved_at_ms)


@runtime_checkable
class StateRepositoryPort(Protocol):
    async def insert_position(self, position: Position) -> None: ...

    async def insert_position_with_intent(
        self,
        position: Position,
        intent: OrderIntent,
        audit: AuditRecord | None = None,
        risk: RiskReservation | None = None,
    ) -> int | None: ...

    async def update_position_with_settlement(
        self, position: Position, expected_version: int, realized_pnl_quote: Decimal, now_ms: int
    ) -> None: ...

    async def update_position_with_release(self, position: Position, expected_version: int, now_ms: int) -> None: ...

    async def count_orders_with_status(self, status: OrderStatus) -> int: ...

    async def update_position(self, position: Position, expected_version: int) -> None: ...

    async def update_position_with_intent(self, position: Position, expected_version: int, intent: OrderIntent) -> None: ...

    async def get_position(self, position_id: str) -> Position | None: ...

    async def get_active_positions(self) -> tuple[Position, ...]: ...

    async def record_order_intent(self, intent: OrderIntent) -> None: ...

    async def update_order_status(self, update: OrderStatusUpdate) -> None: ...

    async def get_orders_for_position(self, position_id: str) -> tuple[OrderJournalEntry, ...]: ...

    async def append_audit(self, record: AuditRecord) -> int: ...


# ---- exchange and market data ------------------------------------------------------


class CancelOutcome(str, Enum):
    CANCELED = "CANCELED"
    NOT_OPEN = "NOT_OPEN"  # unknown cid, or already filled/canceled: query to learn which


@dataclass(frozen=True, slots=True)
class OrderResult:
    """Exchange view of one order. fills are only populated where the exchange returns them."""

    client_order_id: str
    exchange_order_id: str | None
    status: OrderStatus
    executed_qty: Decimal
    fills: tuple[Fill, ...] = ()

    def __post_init__(self) -> None:
        if not isinstance(self.status, OrderStatus) or self.status is OrderStatus.INTENT:
            raise InvariantViolationError("OrderResult.status must be an exchange status")
        require_decimal("executed_qty", self.executed_qty, non_negative=True)
        if self.status is OrderStatus.NOT_FOUND and (self.exchange_order_id is not None or self.executed_qty != 0):
            raise InvariantViolationError("NOT_FOUND cannot carry exchange id or executed qty")


@dataclass(frozen=True, slots=True)
class OcoResult:
    list_client_order_id: str
    order_list_id: str
    list_order_status: str


@dataclass(frozen=True, slots=True)
class BookTick:
    """Top-of-book tick. received_monotonic_ms is captured in the monotonic domain
    at socket-parse time (TCORE-AUD-1.12): freshness checks compare monotonic to
    monotonic, so wall-clock steps cannot fake tick age."""

    symbol: str
    update_id: int
    bid: Decimal
    bid_qty: Decimal
    ask: Decimal
    ask_qty: Decimal
    received_monotonic_ms: int

    def __post_init__(self) -> None:
        for name in ("bid", "ask"):
            require_decimal(name, getattr(self, name), positive=True)
        for name in ("bid_qty", "ask_qty"):
            require_decimal(name, getattr(self, name), non_negative=True)
        _check_ms("received_monotonic_ms", self.received_monotonic_ms)

    def age_ms(self, now_monotonic_ms: int) -> int:
        """Elapsed ms in the monotonic domain; a reversed reading raises (clock-domain defect)."""
        return timing.age_ms(now_monotonic_ms, self.received_monotonic_ms)


@runtime_checkable
class ExchangePort(Protocol):
    async def sync_time(self) -> int: ...

    async def get_reference_price(self, symbol: str) -> Decimal: ...

    async def get_symbol_filters(self, symbol: str) -> SymbolFilters: ...

    async def place_entry_ioc(
        self, symbol: str, client_order_id: str, quantity: Decimal, limit_price: Decimal
    ) -> OrderResult: ...

    async def place_market_sell(self, symbol: str, client_order_id: str, quantity: Decimal) -> OrderResult: ...

    async def place_protective_oco(
        self,
        symbol: str,
        oco_ids: ids.OcoClientOrderIds,
        quantity: Decimal,
        take_profit_price: Decimal,
        stop_price: Decimal,
        stop_limit_price: Decimal,
    ) -> OcoResult: ...

    async def query_order(self, symbol: str, client_order_id: str) -> OrderResult: ...

    async def get_order_fills(self, symbol: str, exchange_order_id: str) -> tuple[Fill, ...]: ...

    async def cancel_order(self, symbol: str, client_order_id: str) -> CancelOutcome: ...

    async def get_open_order_ids(self, symbol: str) -> tuple[str, ...]: ...

    async def get_asset_balance(self, asset: str) -> Decimal: ...


@dataclass(frozen=True, slots=True)
class EntrySignal:
    symbol: str
    signal_id: str
    raw_params: Mapping[str, Any] | None = None  # optional per-signal override (strategy/AI), validated by ParamGatePort


@runtime_checkable
class SignalSourcePort(Protocol):
    """Pure strategy: sees every fresh tick, may emit an entry signal. No I/O, deterministic."""

    def on_tick(self, tick: BookTick) -> EntrySignal | None: ...
