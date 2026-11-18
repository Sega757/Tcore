"""StartupReconcileUseCase: fail-closed gate before any trading.

For each configured symbol (under its lock): read the stored position (state_hash
verified by the repository), build an exchange snapshot (open orders, base balance,
reference price, entry lookup by cid with /myTrades fills), classify with the pure
domain `reconcile()`, audit the decision, then act. Any error inside reconcile halts:
the runtime only reaches RUNNING if every symbol reconciled cleanly.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from decimal import Decimal

from tcore.application.coordinator import EngineCoordinator, RuntimeStatus
from tcore.application.emergency_close import EmergencyCloseUseCase
from tcore.application.errors import ExchangeError, StorageError
from tcore.application.orders import (
    FINAL_STATUSES,
    QUERY_ATTEMPTS,
    QUERY_INTERVAL_MS,
    audit,
    current_oco_ids,
    journal_result,
    journal_status,
    load_fills,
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
                except (ExchangeError, StorageError, DomainError) as exc:
                    await self._coordinator.handle_error(exc, self._exchange)
                    await self._coordinator.halt("RECONCILE_FAILED", f"{symbol}: {type(exc).__name__}: {exc}")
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
        now = self._clock.now_ms
        if action is A.RETRY_ENTRY_QUERY:
            await self._coordinator.halt("ENTRY_UNRESOLVED", f"{position.symbol}: {decision.reason}")
        elif action in (A.ADOPT_ENTRY_RESULT, A.ABANDON_ENTRY, A.ACK_PROTECTION, A.MARK_CLOSED):
            if decision.event is None:
                raise DomainError(f"{action.value} without event")
            nxt = fsm.transition(position, decision.event, now())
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
