"""StartupReconcileUseCase: fail-closed gate before any trading.

For each configured symbol (under its lock): read the stored position (state_hash
verified by the repository), build an exchange snapshot (open orders, base balance,
reference price, entry lookup by cid with /myTrades fills), classify with the pure
domain `reconcile()`, audit the decision, then act. Any error inside reconcile halts:
the runtime only reaches RUNNING if every symbol reconciled cleanly.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from contextlib import suppress
from decimal import Decimal

from tcore.application.coordinator import EngineCoordinator, RuntimeStatus
from tcore.application.emergency_close import PENDING_STATUSES, EmergencyCloseUseCase
from tcore.application.errors import ExchangeError, OrderNotFoundError, StorageError
from tcore.application.orders import (
    FINAL_STATUSES,
    QUERY_ATTEMPTS,
    QUERY_INTERVAL_MS,
    audit,
    current_oco_ids,
    journal_result,
    journal_status,
    load_fills,
    resolve_order,
)
from tcore.application.ports import (
    AuditSource,
    ClockPort,
    ExchangePort,
    OrderStatus,
    OrderStatusUpdate,
    RiskParams,
    StateRepositoryPort,
)
from tcore.application.protection import ProtectionService
from tcore.application.risk_settlement import RiskSettlementService
from tcore.domain import fsm, ids
from tcore.domain.errors import DomainError, StateIntegrityError
from tcore.domain.model import Position, PositionState
from tcore.domain.quantize import Fill, SymbolFilters, average_fill_price
from tcore.domain.reconcile import (
    EntryLookup,
    EntryLookupStatus,
    OpenOrderView,
    ReconcileAction,
    ReconcileDecision,
    SymbolSnapshot,
    reconcile,
)

A = ReconcileAction


def managed_balance(total: Decimal, asset: str, reserved: Mapping[str, Decimal]) -> Decimal:
    """Exchange balance attributable to the strategy: total minus the operator-declared reserve."""
    left = total - reserved.get(asset, Decimal(0))
    return left if left > 0 else Decimal(0)


class StartupReconcileUseCase:
    def __init__(
        self,
        symbols: Sequence[str],
        repo: StateRepositoryPort,
        exchange: ExchangePort,
        clock: ClockPort,
        coordinator: EngineCoordinator,
        filters: Mapping[str, SymbolFilters],
        params: RiskParams,
        protection: ProtectionService,
        emergency: EmergencyCloseUseCase,
        settlement: RiskSettlementService,
        reserved: Mapping[str, Decimal] | None = None,
    ) -> None:
        missing = [s for s in symbols if s not in filters]
        if missing:
            raise ValueError(f"no filters for symbols {missing}")
        self._symbols = tuple(symbols)
        self._repo = repo
        self._exchange = exchange
        self._clock = clock
        self._coordinator = coordinator
        self._filters = dict(filters)
        self._params = params
        self._protection = protection
        self._emergency = emergency
        self._settlement = settlement
        self._reserved = dict(reserved or {})
        self.decisions: list[tuple[str, ReconcileDecision]] = []

    async def run(self) -> RuntimeStatus:
        self._coordinator.begin_reconcile()
        try:
            positions = await self._repo.get_active_positions()
        except StateIntegrityError as exc:
            await self._audit(None, "*", "STATE_CORRUPTION", str(exc), halts=True)
            await self._coordinator.halt("STATE_CORRUPTION", str(exc))
            return self._coordinator.status
        by_symbol = {p.symbol: p for p in positions}
        unconfigured = sorted(set(by_symbol) - set(self._symbols))
        if unconfigured:
            await self._audit(
                None, ",".join(unconfigured), "UNCONFIGURED_SYMBOL", "active position on unconfigured symbol", halts=True
            )
            await self._coordinator.halt("UNCONFIGURED_SYMBOL", f"active positions on {unconfigured}")
            return self._coordinator.status
        for symbol in self._symbols:
            async with self._coordinator.lock(symbol):
                try:
                    await self._reconcile_symbol(symbol, by_symbol.get(symbol))
                except ExchangeError as exc:
                    # handle_error keeps the specific priorities (STATE_CORRUPTION impossible here;
                    # halting exchange codes EXCHANGE_AUTH/BAN/GEOBLOCKED/PROTOCOL land first).
                    # For a non-halting exchange error it only warns, so the reconcile verdict is
                    # the dedicated RECONCILE_FAILED_EXCHANGE, not a silent UNEXPECTED_ERROR.
                    await self._coordinator.handle_error(exc, self._exchange)
                    if not self._coordinator.is_halted:
                        await self._coordinator.halt("RECONCILE_FAILED_EXCHANGE", f"{symbol}: {type(exc).__name__}: {exc}")
                except StorageError as exc:
                    # halt() is first-wins: handle_error would halt UNEXPECTED_ERROR before the
                    # specific code could land (TCORE-AUD-1.8). Halt directly.
                    await self._coordinator.halt("RECONCILE_FAILED_STORAGE", f"{symbol}: {type(exc).__name__}: {exc}")
                except StateIntegrityError as exc:
                    # before the DomainError branch: integrity keeps its dedicated code
                    await self._coordinator.halt("STATE_CORRUPTION", str(exc))
                except DomainError as exc:
                    await self._coordinator.halt("RECONCILE_FAILED_DOMAIN", f"{symbol}: {type(exc).__name__}: {exc}")
            if self._coordinator.is_halted:
                break
        return self._coordinator.finish_reconcile()

    # ---- per symbol --------------------------------------------------------------------------

    async def _reconcile_symbol(self, symbol: str, position: Position | None) -> None:
        filters = self._filters[symbol]
        lookup = EntryLookup(EntryLookupStatus.NOT_QUERIED)
        not_found = 0
        if position is not None and position.state is PositionState.PENDING_BUY:
            lookup, not_found = await self._lookup_entry(position)
        snapshot = SymbolSnapshot(
            symbol=symbol,
            open_orders=tuple(OpenOrderView(cid) for cid in await self._exchange.get_open_order_ids(symbol)),
            base_balance=managed_balance(
                await self._exchange.get_asset_balance(filters.base_asset), filters.base_asset, self._reserved
            ),
            reference_price=await self._exchange.get_reference_price(symbol),
            entry_lookup=lookup,
        )
        decision = reconcile(position, snapshot, filters, not_found)
        self.decisions.append((symbol, decision))
        await self._audit(position, symbol, decision.action.value, decision.reason, halts=decision.halts)
        await self._act(position, decision, lookup, filters)

    async def _lookup_entry(self, position: Position) -> tuple[EntryLookup, int]:
        cid = ids.client_order_id(position.strategy_id, position.symbol, position.signal_id, ids.Leg.ENTRY, 0)
        not_found = 0
        for n in range(QUERY_ATTEMPTS):
            result = await self._exchange.query_order(position.symbol, cid)
            if result.status in FINAL_STATUSES:
                await journal_result(self._repo, self._clock, result)
                fills = await load_fills(self._exchange, position.symbol, result)
                return EntryLookup(EntryLookupStatus.FINAL, fills), not_found
            if result.status is OrderStatus.NOT_FOUND:
                not_found += 1
            if n < QUERY_ATTEMPTS - 1:
                await self._clock.sleep_ms(QUERY_INTERVAL_MS)
        if not_found >= QUERY_ATTEMPTS:
            await journal_status(self._repo, self._clock, cid, OrderStatus.NOT_FOUND)
            return EntryLookup(EntryLookupStatus.NOT_FOUND), not_found
        return EntryLookup(EntryLookupStatus.STILL_OPEN), not_found

    async def _act(
        self, position: Position | None, decision: ReconcileDecision, lookup: EntryLookup, filters: SymbolFilters
    ) -> None:
        action = decision.action
        if decision.halts:
            await self._coordinator.halt(action.value, decision.reason)
            return
        if action is A.RUN:
            return
        if position is None:
            await self._coordinator.halt("RECONCILE_INVARIANT", f"{action.value} without position")
            return
        now_ms = self._clock.now_ms()  # one reading per step (UTC midnight must not skew mid-transaction)
        if action is A.RETRY_ENTRY_QUERY:
            await self._coordinator.halt("ENTRY_UNRESOLVED", f"{position.symbol}: {decision.reason}")
        elif action in (A.ADOPT_ENTRY_RESULT, A.ABANDON_ENTRY, A.ACK_PROTECTION, A.MARK_CLOSED):
            if decision.event is None:
                raise DomainError(f"{action.value} without event")
            if action is A.MARK_CLOSED:
                # CLOSED + realized daily P&L in one transaction (RiskSettlementService).
                # Without real exit fills it closes and halts fail-closed, leaving the
                # reservation OPEN for the operator - never an unpriced silent P&L.
                # now_ms is pinned so the OCO list-row journal and the settlement share one
                # wall-clock reading (UTC midnight must not split them mid-transaction).
                exit_ids = await self._exit_exchange_order_ids(position, now_ms)
                await self._settlement.close_with_settlement(
                    position, exit_exchange_order_ids=exit_ids, filters=filters, now_ms=now_ms
                )
                return
            nxt = fsm.transition(position, decision.event, now_ms)
            if nxt.state in (PositionState.ABANDONED, PositionState.DUST):
                # terminal without exposure: the risk reservation is released in the SAME
                # transaction as the FSM step (TCORE-AUD-1.1); no OPEN reservation survives
                await self._repo.update_position_with_release(nxt, position.version, now_ms)
            else:
                await self._repo.update_position(nxt, position.version)
            if action is A.ACK_PROTECTION:
                await self._ack_journal(nxt)
            if nxt.state is PositionState.FILLED:
                await self._protection.protect(nxt, average_fill_price(lookup.fills), self._params, filters)
        elif action is A.SUBMIT_PROTECTION:
            if position.state is PositionState.FILLED:
                avg = average_fill_price(await self._entry_fills(position))
                await self._protection.protect(position, avg, self._params, filters)
            else:
                await self._protection.submit(position, self._protection.stop_limit_for(position, self._params, filters), filters)
        elif action is A.RESUME_EMERGENCY_EXIT:
            await self._emergency.run(position, filters)
        else:
            await self._coordinator.halt("RECONCILE_INVARIANT", f"unhandled action {action.value}")

    async def _entry_fills(self, position: Position) -> tuple[Fill, ...]:
        entry = next(
            (e for e in await self._repo.get_orders_for_position(position.position_id) if e.leg is ids.Leg.ENTRY),
            None,
        )
        if entry is None or entry.exchange_order_id is None:
            raise DomainError(f"{position.symbol}: FILLED position without journaled entry order id")
        fills = await self._exchange.get_order_fills(position.symbol, entry.exchange_order_id)
        if not fills:
            raise DomainError(f"{position.symbol}: no fills for entry {entry.exchange_order_id}")
        return fills

    async def _exit_exchange_order_ids(self, position: Position, now_ms: int) -> tuple[str, ...]:
        """Real exit order ids for the settlement of a MARK_CLOSED position.

        EMERGENCY journal rows first: a crash between the INTENT commit of an emergency
        attempt and its journal_result leaves rows in PENDING_STATUSES (INTENT/UNKNOWN/ACKED)
        whose executions the journal does not yet show. Each such row is resolved by cid and
        journaled; an attempt that stays unresolved (still ACKED/UNKNOWN on the exchange)
        fails closed with () - pricing P&L from a subset of attempts would book a fake loss,
        and the OCO legs cannot cover an EMERGENCY_EXIT. Then the executed EMERGENCY rows;
        only if none of them executed, the OCO legs of the latest protection attempt (the
        FILLED leg is resolved by cid and journaled onto the list row, same as sync_protected).
        An empty result makes RiskSettlementService halt fail-closed
        (RISK_SETTLEMENT_UNAVAILABLE).
        """
        rows = await self._repo.get_orders_for_position(position.position_id)
        unresolved = False
        for e in (r for r in rows if r.leg is ids.Leg.EMERGENCY and r.status in PENDING_STATUSES):
            result, _ = await resolve_order(self._exchange, self._clock, position.symbol, e.client_order_id)
            if result.status in FINAL_STATUSES:
                await journal_result(self._repo, self._clock, result)
            elif result.status is OrderStatus.NOT_FOUND:
                # the attempt never landed: journal it so the next startup skips it
                await journal_status(self._repo, self._clock, e.client_order_id, OrderStatus.NOT_FOUND)
            else:
                unresolved = True  # fail closed, do not fall through to the OCO legs
                break
        if unresolved:
            return ()
        # re-read: the pending rows resolved above now carry their exchange results
        rows = await self._repo.get_orders_for_position(position.position_id)
        emergency = tuple(
            dict.fromkeys(
                e.exchange_order_id for e in rows if e.leg is ids.Leg.EMERGENCY and e.exchange_order_id and e.executed_qty > 0
            )
        )
        if emergency:
            return emergency
        oco = await current_oco_ids(self._repo, position)
        for leg_cid in (oco.take_profit_id, oco.stop_loss_id):
            leg = await self._exchange.query_order(position.symbol, leg_cid)
            if leg.status is not OrderStatus.FILLED or leg.exchange_order_id is None:
                continue
            # defensive: no list row to journal onto; settlement still works from exchange fills
            with suppress(OrderNotFoundError):
                await self._repo.update_order_status(
                    OrderStatusUpdate(oco.list_id, OrderStatus.FILLED, None, leg.executed_qty, None, now_ms)
                )
            return (leg.exchange_order_id,)
        return ()

    async def _ack_journal(self, position: Position) -> None:
        oco = await current_oco_ids(self._repo, position)
        await self._repo.update_order_status(
            OrderStatusUpdate(oco.list_id, OrderStatus.ACKED, None, Decimal(0), None, self._clock.now_ms())
        )

    async def _audit(self, position: Position | None, symbol: str, action: str, reason: str, *, halts: bool) -> None:
        await audit(
            self._repo,
            self._clock,
            AuditSource.RECONCILE,
            {
                "symbol": symbol,
                "position_id": position.position_id if position else None,
                "state": position.state.value if position else None,
                "action": action,
                "reason": reason,
            },
            action if halts else None,
        )
