"""ProcessTickUseCase: market data freshness, entry execution, protected-position sync.

Entry flow (per symbol, serialized by the coordinator lock):
  gates (fresh tick, runtime allows entries, params in bounds, no active position, size not dust)
  -> audit -> PENDING_BUY + ENTRY INTENT (atomic, fsync) -> LIMIT IOC
  -> unknown outcome: query by cid (+ /myTrades for fills)
  -> ABANDONED | DUST (+alert) | FILLED -> ProtectionService (OCO, or EmergencyClose on reject)
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from typing import Any

from tcore.application.account_risk import AccountRiskGate, ReservationRequest
from tcore.application.coordinator import EngineCoordinator, normalize_reject_code
from tcore.application.errors import (
    ActivePositionExistsError,
    DuplicatePositionError,
    ExchangeError,
    OrderOutcomeUnknownError,
    OrderRejectedError,
    ParamRejectedError,
    RateLimitExceededError,
)
from tcore.application.orders import (
    FINAL_STATUSES,
    audit,
    current_oco_ids,
    journal_result,
    journal_status,
    load_fills,
    resolve_order,
)
from tcore.application.ports import (
    AlertPort,
    AlertSeverity,
    AuditRecord,
    AuditSource,
    BookTick,
    ClockPort,
    EntrySignal,
    ExchangePort,
    OrderIntent,
    OrderStatus,
    OrderStatusUpdate,
    ParamGatePort,
    RiskParams,
    RiskReservation,
    StateRepositoryPort,
)
from tcore.application.protection import ProtectionService
from tcore.application.risk_settlement import RiskSettlementService
from tcore.domain import fsm, ids, timing
from tcore.domain.model import Position, PositionState, new_pending_position
from tcore.domain.pricing import EntryOrder, entry_order
from tcore.domain.quantize import SymbolFilters, average_fill_price, is_dust


def _stale_reason(symbol: str) -> str:
    return f"STALE:{symbol}"


class ProcessTickUseCase:
    def __init__(
        self,
        strategy_id: str,
        repo: StateRepositoryPort,
        exchange: ExchangePort,
        clock: ClockPort,
        coordinator: EngineCoordinator,
        alerts: AlertPort,
        gate: ParamGatePort,
        default_params: RiskParams,
        filters: Mapping[str, SymbolFilters],
        protection: ProtectionService,
        risk: AccountRiskGate,
        settlement: RiskSettlementService,
    ) -> None:
        self._strategy_id = strategy_id
        self._repo = repo
        self._exchange = exchange
        self._clock = clock
        self._coordinator = coordinator
        self._alerts = alerts
        self._gate = gate
        self._params = default_params
        self._filters = dict(filters)
        self._protection = protection
        self._risk = risk
        self._settlement = settlement
        self._last_tick: dict[str, BookTick] = {}

    # ---- market data ---------------------------------------------------------------------

    def _tick_age_ms(self, tick: BookTick) -> int:
        """Age in the monotonic domain (TCORE-AUD-1.12): wall-clock steps cannot fake freshness."""
        return tick.age_ms(self._clock.monotonic_ms())

    def _is_stale(self, tick: BookTick) -> bool:
        return timing.is_stale(self._clock.monotonic_ms(), tick.received_monotonic_ms, int(self._params.max_tick_age_ms))

    async def on_tick(self, tick: BookTick) -> bool:
        """Store the tick and update the per-symbol staleness reason. Returns freshness."""
        reason = _stale_reason(tick.symbol)
        if self._is_stale(tick):
            if reason not in self._coordinator.degrade_reasons:
                self._coordinator.add_reason(reason)
                await self._audit_reject(tick.symbol, None, "STALE_TICK", {"age_ms": self._tick_age_ms(tick)})
            return False
        self._last_tick[tick.symbol] = tick
        self._coordinator.clear_reason(reason)
        return True

    # ---- entry -------------------------------------------------------------------------------

    async def on_entry_signal(self, signal: EntrySignal) -> Position | None:
        async with self._coordinator.lock(signal.symbol):
            return await self._entry(signal)

    async def _entry(self, signal: EntrySignal) -> Position | None:
        symbol = signal.symbol
        filters = self._filters.get(symbol)
        if filters is None:
            await self._audit_reject(symbol, signal.signal_id, "UNKNOWN_SYMBOL", {})
            return None
        tick = self._last_tick.get(symbol)
        if tick is None or self._is_stale(tick):
            if tick is not None:
                self._coordinator.add_reason(_stale_reason(symbol))
            await self._audit_reject(symbol, signal.signal_id, "STALE_TICK", {})
            return None
        allowed, reason = await self._coordinator.entries_allowed()
        if not allowed:
            # reasons are runtime labels (STALE:<SYM>, FEED:<SYM>, status values); the audit
            # record requires ^[A-Z][A-Z0-9_]{1,63}$ - normalize or a WS outage during a
            # signal turns into InvariantViolationError -> UNEXPECTED_ERROR halt
            await self._audit_reject(symbol, signal.signal_id, normalize_reject_code(reason), {})
            return None
        try:
            params = self._gate.check(signal.raw_params) if signal.raw_params is not None else self._params
        except ParamRejectedError as exc:
            await self._audit_reject(symbol, signal.signal_id, exc.code, {"reason": exc.reason}, source=AuditSource.STRATEGY)
            return None
        if any(p.symbol == symbol for p in await self._repo.get_active_positions()):
            await self._audit_reject(symbol, signal.signal_id, "ACTIVE_POSITION_EXISTS", {})
            return None
        order = entry_order(params.max_order_notional, tick.ask, params.max_slippage_bps, filters)
        if is_dust(order.quantity, order.limit_price, filters):
            await self._audit_reject(symbol, signal.signal_id, "QTY_BELOW_MIN", {"quantity": str(order.quantity)})
            return None
        # one wall-clock reading for the whole entry step: position row, intent, decision
        # audit and the risk reservation commit as ONE transaction and must not straddle
        # a UTC-midnight skew of the wall clock (single now_ms per transaction)
        now_ms = self._clock.now_ms()
        position = new_pending_position(self._strategy_id, symbol, signal.signal_id, now_ms)
        cid = ids.client_order_id(self._strategy_id, symbol, signal.signal_id, ids.Leg.ENTRY, 0)
        intent = OrderIntent(
            client_order_id=cid,
            position_id=position.position_id,
            leg=ids.Leg.ENTRY,
            attempt=0,
            request_json=json.dumps(
                {"type": "LIMIT", "timeInForce": "IOC", "quantity": str(order.quantity), "price": str(order.limit_price)}
            ),
            created_at_ms=now_ms,
        )
        decision = AuditRecord(
            ts_ms=now_ms,
            source=AuditSource.STRATEGY,
            payload_json=json.dumps(
                {
                    "symbol": symbol,
                    "signal_id": signal.signal_id,
                    "params": json.loads(params.as_json()),
                    "quantity": str(order.quantity),
                    "limit_price": str(order.limit_price),
                },
                sort_keys=True,
                separators=(",", ":"),
            ),
            guardrails_passed=True,
            reject_code=None,
        )
        try:
            # account-risk admission under the gate lock; the reservation persists in the SAME
            # transaction as the position + intent (TCORE-AUD-1.1, fail-closed)
            request = ReservationRequest.for_now(
                position_id=position.position_id,
                symbol=symbol,
                quote_asset=filters.quote_asset,
                notional_quote=order.quantity * order.limit_price,
                now_ms=now_ms,
            )
            async with self._risk.admission(request) as risk_decision:
                if not risk_decision.allowed:
                    await self._audit_reject(
                        symbol,
                        signal.signal_id,
                        risk_decision.reject_code.value if risk_decision.reject_code else "RISK_REJECTED",
                        {
                            "notional_quote": str(request.notional_quote),
                            "open_exposure_quote": str(risk_decision.open_exposure_quote),
                            "realized_pnl_today_quote": str(risk_decision.realized_pnl_today_quote),
                            "open_positions": risk_decision.open_positions,
                        },
                    )
                    return None
                # one fsync: PENDING_BUY + ENTRY INTENT + passed decision + OPEN reservation
                await self._repo.insert_position_with_intent(
                    position,
                    intent,
                    decision,
                    risk=RiskReservation(
                        position_id=position.position_id,
                        quote_asset=filters.quote_asset,
                        notional_quote=request.notional_quote,
                        reserved_at_ms=now_ms,
                    ),
                )
        except (ActivePositionExistsError, DuplicatePositionError) as exc:
            await self._audit_reject(symbol, signal.signal_id, exc.code, {})
            return None
        return await self._execute_entry(position, cid, order, params, filters)

    async def _execute_entry(
        self, position: Position, cid: str, order: EntryOrder, params: RiskParams, filters: SymbolFilters
    ) -> Position:
        try:
            result = await self._exchange.place_entry_ioc(position.symbol, cid, order.quantity, order.limit_price)
        except OrderRejectedError as exc:
            await journal_status(self._repo, self._clock, cid, OrderStatus.REJECTED, exc.exchange_code)
            return await self._abandon(position, f"rejected {exc.exchange_code}")
        except RateLimitExceededError as exc:
            # 429 means the request was refused: nothing was placed
            await journal_status(self._repo, self._clock, cid, OrderStatus.REJECTED, -1003)
            await self._coordinator.handle_error(exc, self._exchange)
            return await self._abandon(position, "rate limited")
        except OrderOutcomeUnknownError:
            await journal_status(self._repo, self._clock, cid, OrderStatus.UNKNOWN)
            result, _ = await resolve_order(self._exchange, self._clock, position.symbol, cid)
            if result.status is OrderStatus.NOT_FOUND:
                await journal_status(self._repo, self._clock, cid, OrderStatus.NOT_FOUND)
                return await self._abandon(position, "entry not found after unknown outcome")
            if result.status not in FINAL_STATUSES:
                await self._coordinator.halt("ENTRY_UNRESOLVED", f"{position.symbol}: IOC {cid} still {result.status.value}")
                return position
        except ExchangeError as exc:
            # outcome unclear for other failures (ban/auth/protocol): keep UNKNOWN, reconcile resolves
            await journal_status(self._repo, self._clock, cid, OrderStatus.UNKNOWN)
            await self._coordinator.handle_error(exc, self._exchange)
            return position
        await journal_result(self._repo, self._clock, result)
        fills = await load_fills(self._exchange, position.symbol, result)
        resolved = fsm.transition(position, fsm.EntryResolved(fills, filters), self._clock.now_ms())
        if resolved.state is PositionState.DUST:
            # dust is unsellable residual (< minNotional): free the reserved exposure atomically
            await self._repo.update_position_with_release(resolved, position.version, self._clock.now_ms())
            await self._alerts.alert(AlertSeverity.WARNING, "DUST_POSITION", f"{position.symbol}: net {resolved.net_qty}")
            return resolved
        if resolved.state is PositionState.ABANDONED:
            await self._repo.update_position_with_release(resolved, position.version, self._clock.now_ms())
            return resolved
        await self._repo.update_position(resolved, position.version)
        if resolved.state is not PositionState.FILLED:
            return resolved
        return await self._protection.protect(resolved, average_fill_price(fills), params, filters)

    async def _abandon(self, position: Position, reason: str) -> Position:
        abandoned = fsm.transition(position, fsm.EntryAbandoned(reason), self._clock.now_ms())
        await self._repo.update_position_with_release(abandoned, position.version, self._clock.now_ms())
        return abandoned

    # ---- protected position sync ------------------------------------------------------------

    async def sync_protected(self, symbol: str) -> Position | None:
        """PROTECTED_SL_TP: if neither OCO leg is open anymore, find which one filled -> CLOSED."""
        async with self._coordinator.lock(symbol):
            position = next((p for p in await self._repo.get_active_positions() if p.symbol == symbol), None)
            if position is None or position.state is not PositionState.PROTECTED_SL_TP:
                return position
            oco = await current_oco_ids(self._repo, position)
            open_ids = set(await self._exchange.get_open_order_ids(symbol))
            if open_ids & {oco.take_profit_id, oco.stop_loss_id}:
                return position
            for leg_cid in (oco.take_profit_id, oco.stop_loss_id):
                leg = await self._exchange.query_order(symbol, leg_cid)
                if leg.status is OrderStatus.FILLED:
                    await self._repo.update_order_status(
                        OrderStatusUpdate(oco.list_id, OrderStatus.FILLED, None, leg.executed_qty, None, self._clock.now_ms())
                    )
                    filters = self._filters.get(symbol)
                    if filters is None:
                        raise ExchangeError(f"{symbol}: no symbol filters for settlement")
                    exit_ids = (leg.exchange_order_id,) if leg.exchange_order_id else ()
                    # CLOSED + realized daily P&L in one tx; unresolvable P&L halts fail-closed
                    return await self._settlement.close_with_settlement(
                        position, exit_exchange_order_ids=exit_ids, filters=filters
                    )
            missing = fsm.transition(position, fsm.ProtectionMissing(), self._clock.now_ms())
            await self._repo.update_position(missing, position.version)
            await self._coordinator.halt("PROTECTION_MISSING", f"{symbol}: OCO gone and no leg filled")
            return missing

    # ---- audit -------------------------------------------------------------------------------

    async def _audit_reject(
        self,
        symbol: str,
        signal_id: str | None,
        code: str,
        extra: dict[str, Any],
        source: AuditSource = AuditSource.STRATEGY,
    ) -> None:
        await audit(self._repo, self._clock, source, {"symbol": symbol, "signal_id": signal_id, **extra}, code)


__all__ = ["EntrySignal", "ProcessTickUseCase"]
