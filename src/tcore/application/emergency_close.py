"""EmergencyCloseUseCase: market-sell the position after protection failed.

Invariants:
- at most 3 attempts (attempt 0..2), each with its own deterministic cid;
- INTENT is committed before every send;
- the attempt index advances ONLY after a definitive non-execution (REJECTED, or a
  final EXPIRED/CANCELED/REJECTED status). OrderOutcomeUnknownError never advances:
  the same cid is queried first. Unresolvable uncertainty => RECONCILE_MISMATCH + HALT;
- partial executions are summed from the journal; the remainder is re-sold.
"""

from __future__ import annotations

import json
from decimal import Decimal

from tcore.application.coordinator import EngineCoordinator
from tcore.application.errors import ExchangeError, OrderOutcomeUnknownError, OrderRejectedError
from tcore.application.orders import FINAL_STATUSES, journal_result, journal_status, resolve_order
from tcore.application.ports import (
    AlertPort,
    AlertSeverity,
    ClockPort,
    ExchangePort,
    OrderIntent,
    OrderResult,
    OrderStatus,
    StateRepositoryPort,
)
from tcore.domain import fsm, ids
from tcore.domain.errors import InvariantViolationError
from tcore.domain.model import Position, PositionState
from tcore.domain.quantize import SymbolFilters, floor_to_step, is_dust

PENDING_STATUSES = frozenset({OrderStatus.INTENT, OrderStatus.UNKNOWN, OrderStatus.ACKED})


class EmergencyCloseUseCase:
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

    async def run(self, position: Position, filters: SymbolFilters) -> Position:
        if position.state is not PositionState.EMERGENCY_EXIT:
            raise InvariantViolationError(f"emergency close requires EMERGENCY_EXIT, got {position.state.value}")
        p = position
        entries = {e.attempt: e for e in await self._repo.get_orders_for_position(p.position_id) if e.leg is ids.Leg.EMERGENCY}
        sold = sum((e.executed_qty for e in entries.values()), Decimal(0))
        try:
            reference = await self._exchange.get_reference_price(p.symbol)
        except ExchangeError as exc:
            return await self._give_up(p, f"reference price unavailable: {exc}")

        for attempt in range(ids.MAX_ATTEMPT + 1):
            remaining = self._remaining(p, sold, filters)
            if is_dust(remaining, reference, filters):
                return await self._close(p, remaining)
            cid = ids.client_order_id(p.strategy_id, p.symbol, p.signal_id, ids.Leg.EMERGENCY, attempt)
            entry = entries.get(attempt)
            try:
                if entry is None:
                    await self._repo.record_order_intent(
                        OrderIntent(
                            client_order_id=cid,
                            position_id=p.position_id,
                            leg=ids.Leg.EMERGENCY,
                            attempt=attempt,
                            request_json=json.dumps({"type": "MARKET", "side": "SELL", "quantity": str(remaining)}),
                            created_at_ms=self._clock.now_ms(),
                        )
                    )
                    result = await self._send(p.symbol, cid, remaining)
                elif entry.status in PENDING_STATUSES:
                    result = await self._resolve(p.symbol, cid)
                else:
                    continue  # already final and already counted in `sold`
            except OrderRejectedError as exc:
                await journal_status(self._repo, self._clock, cid, OrderStatus.REJECTED, exc.exchange_code)
                await self._alerts.alert(AlertSeverity.WARNING, "EMERGENCY_REJECTED", f"attempt {attempt}: {exc}")
                continue
            except ExchangeError as exc:
                return await self._give_up(p, f"attempt {attempt}: {exc}")
            if result is None:
                return await self._give_up(p, f"attempt {attempt}: outcome of {cid} unresolved")
            await journal_result(self._repo, self._clock, result)
            sold += result.executed_qty

        remaining = self._remaining(p, sold, filters)
        if is_dust(remaining, reference, filters):
            return await self._close(p, remaining)
        return await self._give_up(p, f"{remaining} still unsold after {ids.MAX_ATTEMPT + 1} attempts")

    @staticmethod
    def _remaining(p: Position, sold: Decimal, filters: SymbolFilters) -> Decimal:
        left = p.net_qty - sold
        return floor_to_step(left, filters.step_size) if left > 0 else Decimal(0)

    async def _send(self, symbol: str, cid: str, quantity: Decimal) -> OrderResult | None:
        try:
            return await self._exchange.place_market_sell(symbol, cid, quantity)
        except OrderOutcomeUnknownError:
            await journal_status(self._repo, self._clock, cid, OrderStatus.UNKNOWN)
            return await self._resolve(symbol, cid)

    async def _resolve(self, symbol: str, cid: str) -> OrderResult | None:
        result, _ = await resolve_order(self._exchange, self._clock, symbol, cid)
        return result if result.status in FINAL_STATUSES else None

    async def _close(self, p: Position, residual: Decimal) -> Position:
        closed = fsm.transition(p, fsm.ExitFilled(), self._clock.now_ms())
        await self._repo.update_position(closed, p.version)
        if residual > 0:
            await self._alerts.alert(AlertSeverity.WARNING, "DUST_RESIDUAL", f"{p.symbol}: {residual} left unsold")
        return closed

    async def _give_up(self, p: Position, reason: str) -> Position:
        mismatch = fsm.transition(p, fsm.EmergencyAttemptsExhausted(), self._clock.now_ms())
        await self._repo.update_position(mismatch, p.version)
        await self._coordinator.halt("EMERGENCY_EXIT_FAILED", f"{p.symbol} {p.position_id}: {reason}")
        return mismatch
