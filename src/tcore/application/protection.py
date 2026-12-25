"""ProtectionService: FILLED -> PROTECTING (+ OCO intent, atomic) -> OCO -> PROTECTED_SL_TP.

OCO rejected       -> EMERGENCY_EXIT and EmergencyCloseUseCase immediately.
OCO outcome unknown -> probe the take-profit leg, then the stop-loss leg (direct
                       query_order, no resolve_order spin: a resting leg is ACKED, not a
                       final status, and probing stops without an extra sleep the moment
                       one leg answers); both legs NOT_FOUND -> resubmit once with the same
                       ids (safe: ids are unique among open orders); a leg outside the alive
                       whitelist (including FILLED/CANCELED/EXPIRED/REJECTED and an unusable
                       UNKNOWN) is never silently ACKed -> PROTECTION_UNRESOLVED + HALT
                       (fail closed, startup reconcile reclassifies with a fresh snapshot).
"""

from __future__ import annotations

import json
from decimal import Decimal

from tcore.application.coordinator import EngineCoordinator
from tcore.application.emergency_close import EmergencyCloseUseCase
from tcore.application.errors import OrderOutcomeUnknownError, OrderRejectedError
from tcore.application.orders import QUERY_ATTEMPTS, QUERY_INTERVAL_MS, current_oco_ids, journal_status
from tcore.application.ports import (
    ClockPort,
    ExchangePort,
    OrderIntent,
    OrderResult,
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

# Whitelist of exchange-side statuses that mean the OCO is still resting and may be ACKed
# into PROTECTED_SL_TP. Everything else - FILLED/CANCELED/EXPIRED/REJECTED (the defense
# already executed or is gone) and an unusable UNKNOWN - fails closed into
# PROTECTION_UNRESOLVED. PARTIALLY_FILLED stays here (same treatment as before this
# whitelist existed), but its partial-fill settlement semantics remain UNVERIFIED until
# the live Testnet run (R&D Track 1).
_ALIVE_LEG = frozenset({OrderStatus.ACKED, OrderStatus.PARTIALLY_FILLED})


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
            leg = await self._probe_oco_legs(protecting, oco)
            if leg is not None and leg.status in _ALIVE_LEG:
                # a leg is still resting on the exchange (ACKED or PARTIALLY_FILLED): the OCO is alive
                return await self._acknowledge(protecting, oco.list_id, None)
            if leg is not None:
                # protection already executed or gone (FILLED/CANCELED/EXPIRED/REJECTED), or the
                # exchange answered an unusable UNKNOWN: ACKing would claim PROTECTED_SL_TP for a
                # defense that is not resting. Fail closed; the startup reconcile reclassifies the
                # PROTECTING position with a fresh snapshot (MARK_CLOSED / SUBMIT_PROTECTION).
                await self._coordinator.halt(
                    "PROTECTION_UNRESOLVED",
                    f"{protecting.symbol}: OCO leg {leg.client_order_id} is {leg.status.value} after unknown outcome",
                )
                return protecting
            if resubmitted:
                await self._coordinator.halt("PROTECTION_UNRESOLVED", f"{protecting.symbol}: OCO outcome unknown twice")
                return protecting
            return await self.submit(protecting, stop_limit_price, filters, resubmitted=True)
        return await self._acknowledge(protecting, oco.list_id, res.order_list_id)

    async def _probe_oco_legs(self, protecting: Position, oco: ids.OcoClientOrderIds) -> OrderResult | None:
        """First non-NOT_FOUND answer from the OCO legs (TP, then SL), or None when both stay
        NOT_FOUND for QUERY_ATTEMPTS rounds.

        Direct query_order probes instead of resolve_order: a resting OCO leg answers ACKED,
        which is not a final status, so resolve_order would sleep through all its attempts
        under the symbol lock. Here the loop ends immediately, without an extra sleep, the
        moment one leg answers anything.
        """
        for round_n in range(QUERY_ATTEMPTS):
            if round_n:
                await self._clock.sleep_ms(QUERY_INTERVAL_MS)
            tp = await self._exchange.query_order(protecting.symbol, oco.take_profit_id)
            if tp.status is not OrderStatus.NOT_FOUND:
                return tp
            sl = await self._exchange.query_order(protecting.symbol, oco.stop_loss_id)
            if sl.status is not OrderStatus.NOT_FOUND:
                return sl
        return None

    async def _acknowledge(self, protecting: Position, list_cid: str, order_list_id: str | None) -> Position:
        await self._repo.update_order_status(
            OrderStatusUpdate(list_cid, OrderStatus.ACKED, order_list_id, Decimal(0), None, self._clock.now_ms())
        )
        protected = fsm.transition(protecting, fsm.ProtectionAcked(), self._clock.now_ms())
        await self._repo.update_position(protected, protecting.version)
        return protected
