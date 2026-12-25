"""ProtectionService: FILLED -> PROTECTING (+ OCO intent, atomic) -> OCO -> PROTECTED_SL_TP.

OCO rejected       -> EMERGENCY_EXIT and EmergencyCloseUseCase immediately.
OCO outcome unknown -> query the take-profit leg by cid, then the stop-loss leg; both
                       not found -> resubmit once with the same ids (safe: ids are unique
                       among open orders); a leg already FILLED/CANCELED/EXPIRED/REJECTED
                       is never silently ACKed -> PROTECTION_UNRESOLVED + HALT (fail closed,
                       startup reconcile reclassifies with a fresh snapshot).
"""

from __future__ import annotations

import json
from decimal import Decimal

from tcore.application.coordinator import EngineCoordinator
from tcore.application.emergency_close import EmergencyCloseUseCase
from tcore.application.errors import OrderOutcomeUnknownError, OrderRejectedError
from tcore.application.orders import current_oco_ids, journal_status, resolve_order
from tcore.application.ports import (
    ClockPort,
    ExchangePort,
    OrderIntent,
    OrderStatus,
    OrderStatusUpdate,
    RiskParams,
    StateRepositoryPort,
)
from tcore.domain import fsm, ids
from tcore.domain.errors import InvariantViolationError
from tcore.domain.model import Position, PositionState
from tcore.domain.pricing import protection_prices
from tcore.domain.quantize import SymbolFilters, stop_limit_price_for_sell

# Terminal leg outcomes after an unknown OCO submission: the protection already executed
# (FILLED) or is gone (CANCELED/EXPIRED/REJECTED). Such a leg is never silently ACKed
# into PROTECTED_SL_TP. PARTIALLY_FILLED is deliberately NOT here: partial OCO-leg
# semantics stay UNVERIFIED until the live Testnet run (R&D Track 1).
_GONE_OR_DONE = frozenset({OrderStatus.FILLED, OrderStatus.CANCELED, OrderStatus.EXPIRED, OrderStatus.REJECTED})


class ProtectionService:
    def __init__(
        self,
        repo: StateRepositoryPort,
        exchange: ExchangePort,
        clock: ClockPort,
        coordinator: EngineCoordinator,
        emergency: EmergencyCloseUseCase,
    ) -> None:
        self._repo = repo
        self._exchange = exchange
        self._clock = clock
        self._coordinator = coordinator
        self._emergency = emergency

    async def protect(self, position: Position, avg_entry_price: Decimal, params: RiskParams, filters: SymbolFilters) -> Position:
        if position.state is not PositionState.FILLED:
            raise InvariantViolationError(f"protect requires FILLED, got {position.state.value}")
        prices = protection_prices(
            avg_entry_price, params.stop_loss_pct, params.take_profit_pct, params.max_slippage_bps, filters
        )
        oco = ids.oco_client_order_ids(position.strategy_id, position.symbol, position.signal_id, 0)
        intent = OrderIntent(
            client_order_id=oco.list_id,
            position_id=position.position_id,
            leg=ids.Leg.PROTECT_OCO,
            attempt=0,
            request_json=json.dumps(
                {
                    "quantity": str(position.net_qty),
                    "take_profit": str(prices.take_profit_price),
                    "stop": str(prices.stop_price),
                    "stop_limit": str(prices.stop_limit_price),
                }
            ),
            created_at_ms=self._clock.now_ms(),
        )
        protecting = fsm.transition(
            position, fsm.ProtectionSubmitted(prices.stop_price, prices.take_profit_price, filters), self._clock.now_ms()
        )
        await self._repo.update_position_with_intent(protecting, position.version, intent)
        return await self.submit(protecting, prices.stop_limit_price, filters)

    def stop_limit_for(self, position: Position, params: RiskParams, filters: SymbolFilters) -> Decimal:
        if position.stop_price is None:
            raise InvariantViolationError("position has no stop price")
        return stop_limit_price_for_sell(position.stop_price, params.max_slippage_bps, filters.tick_size)

    async def submit(
        self, protecting: Position, stop_limit_price: Decimal, filters: SymbolFilters, *, resubmitted: bool = False
    ) -> Position:
        if protecting.state is not PositionState.PROTECTING:
            raise InvariantViolationError(f"submit requires PROTECTING, got {protecting.state.value}")
        if protecting.stop_price is None or protecting.take_price is None:
            raise InvariantViolationError("PROTECTING position without prices")
        oco = await current_oco_ids(self._repo, protecting)
        try:
            res = await self._exchange.place_protective_oco(
                protecting.symbol, oco, protecting.net_qty, protecting.take_price, protecting.stop_price, stop_limit_price
            )
        except OrderRejectedError as exc:
            await journal_status(self._repo, self._clock, oco.list_id, OrderStatus.REJECTED, exc.exchange_code)
            emergency = fsm.transition(protecting, fsm.ProtectionRejected(str(exc.exchange_code)), self._clock.now_ms())
            await self._repo.update_position(emergency, protecting.version)
            return await self._emergency.run(emergency, filters)
        except OrderOutcomeUnknownError:
            await journal_status(self._repo, self._clock, oco.list_id, OrderStatus.UNKNOWN)
            leg, _ = await resolve_order(self._exchange, self._clock, protecting.symbol, oco.take_profit_id)
            if leg.status is OrderStatus.NOT_FOUND:
                # the TP leg does not exist: the OCO may still be resting on the SL leg
                leg, _ = await resolve_order(self._exchange, self._clock, protecting.symbol, oco.stop_loss_id)
                if leg.status is OrderStatus.NOT_FOUND:
                    if resubmitted:
                        await self._coordinator.halt("PROTECTION_UNRESOLVED", f"{protecting.symbol}: OCO outcome unknown twice")
                        return protecting
                    return await self.submit(protecting, stop_limit_price, filters, resubmitted=True)
            if leg.status in _GONE_OR_DONE:
                # protection already executed or gone: ACKing would claim PROTECTED_SL_TP for a
                # filled/cancelled defense. Fail closed; the startup reconcile reclassifies the
                # PROTECTING position with a fresh snapshot (MARK_CLOSED / SUBMIT_PROTECTION).
                await self._coordinator.halt(
                    "PROTECTION_UNRESOLVED",
                    f"{protecting.symbol}: OCO leg {leg.client_order_id} is {leg.status.value} after unknown outcome",
                )
                return protecting
            # leg still open on the exchange (NEW or PARTIALLY_FILLED): the OCO is alive
            return await self._acknowledge(protecting, oco.list_id, None)
        return await self._acknowledge(protecting, oco.list_id, res.order_list_id)

    async def _acknowledge(self, protecting: Position, list_cid: str, order_list_id: str | None) -> Position:
        await self._repo.update_order_status(
            OrderStatusUpdate(list_cid, OrderStatus.ACKED, order_list_id, Decimal(0), None, self._clock.now_ms())
        )
        protected = fsm.transition(protecting, fsm.ProtectionAcked(), self._clock.now_ms())
        await self._repo.update_position(protected, protecting.version)
        return protected
