"""Account-level exposure and loss gate (TCORE-AUD-1.1).

Trust model (defense in depth):
- one asyncio lock serializes admission inside the process;
- a POSIX single-instance lock (SingleInstanceLock, TCORE-AUD-1.7) guarantees
  at most one trading process per database, so the in-process lock is the only
  serialization needed for check-then-reserve.

Admission contract: `admission()` yields the decision under the gate lock; the
caller MUST persist the reservation in the SAME SQLite transaction as the ENTRY
intent (`insert_position_with_intent(..., risk=...)`) while still inside the
context. The reservation is never a standalone transaction - a crash cannot
leave an orphan reservation or an unreserved live position.

Daily P&L fixation is atomic with every terminal FSM transition
(update_position_with_settlement / update_position_with_release). Third-asset
commissions without an execution-time quote valuation fail closed
(UnpricedCommissionError -> the close stays recorded, the reservation stays
OPEN, the runtime halts for operator review).
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from enum import Enum
from types import MappingProxyType
from typing import Any, Protocol

from tcore.domain.quantize import Fill
from tcore.domain.timing import require_int_ms, utc_day_start_ms

_MS_PER_DAY = 86_400_000


class RiskRejectCode(str, Enum):
    DAILY_LOSS_LIMIT = "DAILY_LOSS_LIMIT"
    MAX_OPEN_POSITIONS = "MAX_OPEN_POSITIONS"
    ACCOUNT_EXPOSURE_LIMIT = "ACCOUNT_EXPOSURE_LIMIT"


def require_decimal(name: str, value: Decimal, *, strictly_positive: bool = False) -> Decimal:
    if not isinstance(value, Decimal):
        raise TypeError(f"{name} must be Decimal, got {type(value).__name__}")
    if not value.is_finite():
        raise ValueError(f"{name} must be finite, got {value}")
    if strictly_positive and value <= 0:
        raise ValueError(f"{name} must be > 0, got {value}")
    return value


def _require_nonempty(name: str, value: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{name} must be a non-empty string")
    return value


@dataclass(frozen=True, slots=True)
class RiskLimits:
    max_account_exposure_quote: Decimal
    max_daily_loss_quote: Decimal
    max_open_positions: int

    def __post_init__(self) -> None:
        require_decimal("max_account_exposure_quote", self.max_account_exposure_quote, strictly_positive=True)
        require_decimal("max_daily_loss_quote", self.max_daily_loss_quote, strictly_positive=True)
        if isinstance(self.max_open_positions, bool) or not isinstance(self.max_open_positions, int):
            raise TypeError("max_open_positions must be int")
        if self.max_open_positions < 1:
            raise ValueError("max_open_positions must be >= 1")


@dataclass(frozen=True, slots=True)
class ReservationRequest:
    position_id: str
    symbol: str
    quote_asset: str
    notional_quote: Decimal
    now_ms: int
    day_start_ms: int

    def __post_init__(self) -> None:
        _require_nonempty("position_id", self.position_id)
        _require_nonempty("symbol", self.symbol)
        _require_nonempty("quote_asset", self.quote_asset)
        require_decimal("notional_quote", self.notional_quote, strictly_positive=True)
        require_int_ms("now_ms", self.now_ms)
        require_int_ms("day_start_ms", self.day_start_ms)
        if self.day_start_ms > self.now_ms or self.day_start_ms % _MS_PER_DAY != 0:
            raise ValueError("day_start_ms must be UTC midnight and <= now_ms")

    @classmethod
    def for_now(cls, position_id: str, symbol: str, quote_asset: str, notional_quote: Decimal, now_ms: int) -> ReservationRequest:
        return cls(
            position_id=position_id,
            symbol=symbol,
            quote_asset=quote_asset,
            notional_quote=notional_quote,
            now_ms=now_ms,
            day_start_ms=utc_day_start_ms(now_ms),
        )


@dataclass(frozen=True, slots=True)
class RiskDecision:
    allowed: bool
    reject_code: RiskRejectCode | None
    open_exposure_quote: Decimal
    realized_pnl_today_quote: Decimal
    open_positions: int


@dataclass(frozen=True, slots=True)
class RiskSnapshot:
    """Read-only risk state for monitoring (panel/Telegram later); no writes, no decisions."""

    quote_asset: str
    day_start_ms: int
    realized_pnl_today_quote: Decimal
    open_exposure_quote: Decimal
    open_positions: int
    limits: RiskLimits

    @property
    def daily_loss_breached(self) -> bool:
        return self.realized_pnl_today_quote <= -self.limits.max_daily_loss_quote

    @property
    def exposure_headroom_quote(self) -> Decimal:
        headroom = self.limits.max_account_exposure_quote - self.open_exposure_quote
        return headroom if headroom > 0 else Decimal("0")

    @property
    def positions_headroom(self) -> int:
        return max(0, self.limits.max_open_positions - self.open_positions)

    def as_json(self) -> str:
        return json.dumps(
            {
                "quote_asset": self.quote_asset,
                "day_start_ms": self.day_start_ms,
                "realized_pnl_today_quote": str(self.realized_pnl_today_quote),
                "open_exposure_quote": str(self.open_exposure_quote),
                "open_positions": self.open_positions,
                "max_account_exposure_quote": str(self.limits.max_account_exposure_quote),
                "max_daily_loss_quote": str(self.limits.max_daily_loss_quote),
                "max_open_positions": self.limits.max_open_positions,
                "daily_loss_breached": self.daily_loss_breached,
                "exposure_headroom_quote": str(self.exposure_headroom_quote),
                "positions_headroom": self.positions_headroom,
            },
            sort_keys=True,
            separators=(",", ":"),
        )


class RiskLedgerError(RuntimeError):
    """A risk-ledger invariant is violated or the ledger cannot be reconciled."""


class UnsettledTerminalReservationError(RiskLedgerError):
    """A terminal position still has an OPEN risk reservation and needs review."""


class UnpricedCommissionError(RiskLedgerError):
    """A commission in a third asset has no execution-time quote valuation."""


@dataclass(frozen=True, slots=True)
class PnlFill:
    """A fill paired with its explicit quote value for a third-asset commission.

    ``commission_quote_value`` is the quote-currency value of this fill's full
    commission, not a unit conversion rate. It must be recorded/derived at the
    fill's execution time by the caller. It is only required when the
    commission asset is neither the base nor the quote asset.
    """

    fill: Fill
    commission_quote_value: Decimal | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.fill, Fill):
            raise TypeError("fill must be the production Fill type")
        if self.commission_quote_value is not None:
            require_decimal("commission_quote_value", self.commission_quote_value)
            if self.commission_quote_value < 0:
                raise ValueError("commission_quote_value must be >= 0")


class AccountRiskLedgerPort(Protocol):
    async def open_exposure_quote(self, quote_asset: str) -> Decimal: ...
    async def realized_pnl_today_quote(self, quote_asset: str, day_start_ms: int) -> Decimal: ...
    async def open_position_count(self, quote_asset: str) -> int: ...
    async def open_reservation_ids(self, quote_asset: str) -> tuple[str, ...]: ...
    async def position_states(self) -> Mapping[str, str]: ...
    async def snapshot(self, quote_asset: str, day_start_ms: int) -> tuple[Decimal, Decimal, int]: ...
    async def release(self, position_id: str, now_ms: int) -> None: ...
    async def settle(self, position_id: str, realized_pnl_quote: Decimal, now_ms: int) -> None: ...


class AccountRiskGate:
    """Serialize cross-symbol risk checks; reservations persist atomically via the repo."""

    def __init__(self, ledger: AccountRiskLedgerPort, limits: RiskLimits) -> None:
        self._ledger = ledger
        self._limits = limits
        self._admission_lock = asyncio.Lock()

    @asynccontextmanager
    async def admission(self, request: ReservationRequest) -> AsyncIterator[RiskDecision]:
        """Evaluate limits under the gate lock; keep the lock until the caller has
        persisted the atomic reserve (insert_position_with_intent with risk=...)."""
        async with self._admission_lock:
            yield await self.evaluate(request)

    async def evaluate(self, request: ReservationRequest) -> RiskDecision:
        """Pure read: current ledger state vs limits. No writes, no reservation."""
        exposure = await self._ledger.open_exposure_quote(request.quote_asset)
        pnl = await self._ledger.realized_pnl_today_quote(request.quote_asset, request.day_start_ms)
        count = await self._ledger.open_position_count(request.quote_asset)
        if pnl <= -self._limits.max_daily_loss_quote:
            return RiskDecision(False, RiskRejectCode.DAILY_LOSS_LIMIT, exposure, pnl, count)
        if count >= self._limits.max_open_positions:
            return RiskDecision(False, RiskRejectCode.MAX_OPEN_POSITIONS, exposure, pnl, count)
        if exposure + request.notional_quote > self._limits.max_account_exposure_quote:
            return RiskDecision(False, RiskRejectCode.ACCOUNT_EXPOSURE_LIMIT, exposure, pnl, count)
        return RiskDecision(True, None, exposure + request.notional_quote, pnl, count + 1)

    async def release(self, position_id: str, now_ms: int) -> None:
        """Operator/recovery release. Production abandon paths release atomically."""
        _require_nonempty("position_id", position_id)
        require_int_ms("now_ms", now_ms)
        await self._ledger.release(position_id, now_ms)

    async def settle(self, position_id: str, realized_pnl_quote: Decimal, now_ms: int) -> None:
        """Operator/recovery settlement. Production close paths settle atomically."""
        _require_nonempty("position_id", position_id)
        require_decimal("realized_pnl_quote", realized_pnl_quote)
        require_int_ms("now_ms", now_ms)
        await self._ledger.settle(position_id, realized_pnl_quote, now_ms)

    async def snapshot(self, quote_asset: str, now_wall_ms: int) -> RiskSnapshot:
        """Coherent read-only risk state for monitoring."""
        _require_nonempty("quote_asset", quote_asset)
        require_int_ms("now_wall_ms", now_wall_ms)
        day_start = utc_day_start_ms(now_wall_ms)
        pnl, exposure, count = await self._ledger.snapshot(quote_asset, day_start)
        return RiskSnapshot(
            quote_asset=quote_asset,
            day_start_ms=day_start,
            realized_pnl_today_quote=pnl,
            open_exposure_quote=exposure,
            open_positions=count,
            limits=self._limits,
        )

    async def reconcile_startup(self, quote_assets: Sequence[str], now_ms: int) -> tuple[str, ...]:
        """Release only reservations with no position row or ABANDONED state.

        CLOSED or DUST positions with OPEN reservations are NOT silently freed:
        with atomic settlement they can only originate from an older process
        version or a crash of a pre-atomic build. Those cases require explicit
        operator reconciliation (UnsettledTerminalReservationError).
        """
        require_int_ms("now_ms", now_ms)
        states = await self._ledger.position_states()
        released: list[str] = []
        for quote_asset in quote_assets:
            _require_nonempty("quote_asset", quote_asset)
            for position_id in await self._ledger.open_reservation_ids(quote_asset):
                state = states.get(position_id)
                if state is None or state == "ABANDONED":
                    await self._ledger.release(position_id, now_ms)
                    released.append(position_id)
                elif state in {"CLOSED", "DUST"}:
                    raise UnsettledTerminalReservationError(
                        f"terminal position {position_id} is {state} but its risk reservation is OPEN"
                    )
        return tuple(released)


# Developer assumptions for testnet-scale guardrails; not exchange-derived limits.
ACCOUNT_RISK_ENVELOPES: Mapping[str, tuple[Decimal, Decimal]] = MappingProxyType(
    {
        "max_account_exposure_quote": (Decimal("10"), Decimal("10000")),
        "max_daily_loss_quote": (Decimal("5"), Decimal("2000")),
        "max_open_positions": (Decimal("1"), Decimal("50")),
    }
)


def _to_decimal(name: str, value: Any) -> Decimal:
    if isinstance(value, (bool, float)):
        raise ValueError(f"{name}: bool/float is not allowed; use a decimal string")
    if isinstance(value, Decimal):
        result = value
    elif isinstance(value, int):
        result = Decimal(value)
    elif isinstance(value, str):
        try:
            result = Decimal(value.strip())
        except InvalidOperation as exc:
            raise ValueError(f"{name}: {value!r} is not a decimal") from exc
    else:
        raise ValueError(f"{name}: unsupported type {type(value).__name__}")
    if not result.is_finite():
        raise ValueError(f"{name}: non-finite value {result}")
    return result


def parse_account_risk_limits(data: Mapping[str, Any]) -> RiskLimits:
    if not isinstance(data, Mapping):
        raise ValueError("account_risk must be an object")
    expected = set(ACCOUNT_RISK_ENVELOPES)
    missing = expected - set(data)
    unknown = set(data) - expected
    if missing or unknown:
        raise ValueError(f"account_risk: missing={sorted(missing)} unknown={sorted(unknown)}")
    values: dict[str, Decimal] = {}
    for name, (low, high) in ACCOUNT_RISK_ENVELOPES.items():
        value = _to_decimal(name, data[name])
        if not low <= value <= high:
            raise ValueError(f"{name}={value} outside envelope [{low}, {high}]")
        values[name] = value
    positions = values["max_open_positions"]
    if positions != positions.to_integral_value():
        raise ValueError(f"max_open_positions must be integral, got {positions}")
    return RiskLimits(
        max_account_exposure_quote=values["max_account_exposure_quote"],
        max_daily_loss_quote=values["max_daily_loss_quote"],
        max_open_positions=int(positions),
    )


def realized_pnl_quote(
    entry_fills: Sequence[PnlFill],
    exit_fills: Sequence[PnlFill],
    quote_asset: str,
    base_asset: str,
) -> Decimal:
    """Calculate full-close quote P&L with explicit fee valuation.

    Entry base-asset commissions are not added again: their quantity loss must
    already be reflected in the net quantity later sold. Exit base-asset fees
    are valued at that fill's price and deducted. Third-asset fees (for example
    BNB) require ``PnlFill.commission_quote_value`` - the quote-currency value of
    the fill's FULL commission, recorded at execution time, not a unit conversion
    rate. Missing valuations raise UnpricedCommissionError rather than silently
    overstating P&L.

    This helper is for one fully closed long position only. Partial-close and
    cross-quote FX accounting remain outside this patch set.
    """
    _require_nonempty("quote_asset", quote_asset)
    _require_nonempty("base_asset", base_asset)
    if not entry_fills or not exit_fills:
        raise ValueError("realized_pnl_quote requires non-empty entry and exit fills")

    def external_fee_quote(item: PnlFill) -> Decimal:
        if item.commission_quote_value is None:
            raise UnpricedCommissionError(f"commission in {item.fill.commission_asset} has no execution-time quote valuation")
        return item.commission_quote_value

    entry_cost = sum((item.fill.qty * item.fill.price for item in entry_fills), Decimal("0"))
    for item in entry_fills:
        fill = item.fill
        if fill.commission_asset == quote_asset:
            entry_cost += fill.commission
        elif fill.commission_asset == base_asset:
            # Already reflected by net_qty / actual quantity available for exit.
            continue
        else:
            entry_cost += external_fee_quote(item)

    exit_proceeds = sum((item.fill.qty * item.fill.price for item in exit_fills), Decimal("0"))
    for item in exit_fills:
        fill = item.fill
        if fill.commission_asset == quote_asset:
            exit_proceeds -= fill.commission
        elif fill.commission_asset == base_asset:
            exit_proceeds -= fill.commission * fill.price
        else:
            exit_proceeds -= external_fee_quote(item)
    return exit_proceeds - entry_cost
