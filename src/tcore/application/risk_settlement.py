"""RiskSettlementService: atomically fix realized daily P&L on every terminal close (TCORE-AUD-1.1).

Policy:
- realized P&L is computed from real fills: the journaled ENTRY order id plus the
  exit order ids of the close path (filled OCO leg, or EMERGENCY market sells);
- the FSM transition to CLOSED and the ledger settlement commit in one SQLite
  transaction (update_position_with_settlement);
- if the P&L cannot be computed honestly (unpriced third-asset commission, or the
  exchange will not serve the fills), the position still closes - state integrity
  first - but the reservation stays OPEN and the runtime HALTS for operator review.
  Daily P&L is never silently booked incomplete.
"""

from __future__ import annotations

from collections.abc import Sequence
from decimal import Decimal

from tcore.application.account_risk import PnlFill, UnpricedCommissionError, realized_pnl_quote
from tcore.application.coordinator import EngineCoordinator
from tcore.application.errors import ExchangeError, StorageError
from tcore.application.ports import (
    AlertPort,
    AlertSeverity,
    ClockPort,
    ExchangePort,
    StateRepositoryPort,
)
from tcore.domain import fsm, ids
from tcore.domain.errors import DomainError
from tcore.domain.model import Position
from tcore.domain.quantize import Fill, SymbolFilters

CODE_UNPRICED = "RISK_SETTLEMENT_UNPRICED"
CODE_UNAVAILABLE = "RISK_SETTLEMENT_UNAVAILABLE"


class RiskSettlementService:
    def __init__(
        self,
        repo: StateRepositoryPort,
        exchange: ExchangePort,
        clock: ClockPort,
        coordinator: EngineCoordinator,
        alerts: AlertPort,
    ) -> None:
        self._repo = repo
        self._exchange = exchange
        self._clock = clock
        self._coordinator = coordinator
        self._alerts = alerts

    async def close_with_settlement(
        self,
        position: Position,
        *,
        exit_exchange_order_ids: Sequence[str],
        filters: SymbolFilters,
        now_ms: int | None = None,
    ) -> Position:
        """Transition to CLOSED with an atomic P&L fixation, or close and halt fail-closed.

        ``now_ms`` lets a caller pin one wall-clock reading for the whole close (list-row
        journal + FSM step + settlement) so a UTC-midnight boundary cannot split them.
        """
        ts = self._clock.now_ms() if now_ms is None else now_ms  # one reading per transaction
        closed = fsm.transition(position, fsm.ExitFilled(), ts)
        try:
            pnl = await self.realized_pnl_quote(position, filters, exit_exchange_order_ids)
        except (UnpricedCommissionError, ExchangeError, StorageError, DomainError) as exc:
            code = CODE_UNPRICED if isinstance(exc, UnpricedCommissionError) else CODE_UNAVAILABLE
            await self._repo.update_position(closed, position.version)
            await self._alerts.alert(
                AlertSeverity.CRITICAL,
                code,
                f"{position.symbol} {position.position_id}: reservation left OPEN for review ({exc})",
            )
            await self._coordinator.halt(code, f"{position.symbol}: {exc}")
            return closed
        await self._repo.update_position_with_settlement(closed, position.version, pnl, ts)
        return closed

    async def realized_pnl_quote(
        self, position: Position, filters: SymbolFilters, exit_exchange_order_ids: Sequence[str]
    ) -> Decimal:
        entry = await self._fills_for_leg(position, ids.Leg.ENTRY)
        exit_fills: list[Fill] = []
        for order_id in exit_exchange_order_ids:
            if not order_id:
                raise DomainError(f"{position.symbol}: terminal close without an exit exchange order id")
            fills = await self._exchange.get_order_fills(position.symbol, order_id)
            if not fills:
                raise DomainError(f"{position.symbol}: no fills for exit order {order_id}")
            exit_fills.extend(fills)
        if not exit_fills:
            raise DomainError(f"{position.symbol}: no exit fills for {position.position_id}")
        return realized_pnl_quote(
            [PnlFill(f) for f in entry],
            [PnlFill(f) for f in exit_fills],
            filters.quote_asset,
            filters.base_asset,
        )

    async def _fills_for_leg(self, position: Position, leg: ids.Leg) -> tuple[Fill, ...]:
        journal = await self._repo.get_orders_for_position(position.position_id)
        row = next((e for e in journal if e.leg is leg), None)
        if row is None or row.exchange_order_id is None:
            raise DomainError(f"{position.symbol}: no journaled {leg.value} exchange order id for {position.position_id}")
        fills = await self._exchange.get_order_fills(position.symbol, row.exchange_order_id)
        if not fills:
            raise DomainError(f"{position.symbol}: no fills for {leg.value} order {row.exchange_order_id}")
        return fills
