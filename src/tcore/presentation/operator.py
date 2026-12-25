"""Read-only reconcile report and operator resolution of RECONCILE_MISMATCH.

show:    dry-run of the startup classifier (no writes, single query per cid, no sleeps).
resolve: CLOSE    - position is flat (sold manually / by the exchange). Exchange must show
                    no own open orders and a dust base balance (unless --force).
         ABANDON  - nothing was ever bought. Same exchange preconditions as CLOSE.
         PROTECT  - re-arm protection for the base balance actually held: computes stop/take
                    from the reference price and params, writes PROTECTING + a fresh OCO intent
                    (next OCO attempt, never reusing a list id) atomically, then submits the OCO.
Every resolution reads the stored state_hash (corruption refuses) and writes an OPERATOR audit row.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass
from decimal import Decimal
from enum import Enum

from tcore.application.coordinator import EngineCoordinator
from tcore.application.emergency_close import EmergencyCloseUseCase
from tcore.application.orders import FINAL_STATUSES, audit, load_fills
from tcore.application.ports import (
    AlertPort,
    AuditSource,
    ClockPort,
    OrderIntent,
    OrderJournalEntry,
    OrderStatus,
    RiskParams,
)
from tcore.application.protection import ProtectionService
from tcore.application.risk_settlement import RiskSettlementService
from tcore.application.startup_reconcile import managed_balance
from tcore.domain import fsm, ids
from tcore.domain.errors import StateIntegrityError
from tcore.domain.model import Position, PositionState
from tcore.domain.pricing import protection_prices
from tcore.domain.quantize import SymbolFilters, floor_to_step, is_dust
from tcore.domain.reconcile import (
    EntryLookup,
    EntryLookupStatus,
    OpenOrderView,
    ReconcileAction,
    ReconcileDecision,
    SymbolSnapshot,
    reconcile,
)
from tcore.infrastructure.binance.rest import BinanceSpotRestClient
from tcore.infrastructure.sqlite_repo import SqliteStateRepository


class OperatorAction(str, Enum):
    CLOSE = "CLOSE"
    PROTECT = "PROTECT"
    ABANDON = "ABANDON"


class OperatorError(Exception):
    """Refused operator request (precondition not met)."""


@dataclass(frozen=True)
class SymbolRow:
    symbol: str
    position_id: str | None
    db_state: str
    net_qty: str
    exchange_balance: str
    own_open_orders: int
    action: str
    reason: str
    halts: bool


@dataclass(frozen=True)
class ReconcileReport:
    rows: tuple[SymbolRow, ...]
    unknown_orders: tuple[OrderJournalEntry, ...]
    recent_audit: tuple[tuple[int, int, str, bool, str | None, str], ...]
    corruption: str | None

    @property
    def would_halt(self) -> bool:
        return self.corruption is not None or any(r.halts for r in self.rows)

    def render(self) -> str:
        out = ["SYMBOL       STATE                NET_QTY        BALANCE        OWN_OPEN  VERDICT               REASON"]
        if self.corruption:
            out.append(f"STATE_CORRUPTION: {self.corruption}")
        for r in self.rows:
            out.append(
                f"{r.symbol:<12} {r.db_state:<20} {r.net_qty:<14} {r.exchange_balance:<14} {r.own_open_orders:<9} "
                f"{r.action:<21} {r.reason}"
            )
            if r.position_id:
                out.append(f"{'':12} position_id={r.position_id}")
        out.append("")
        out.append(f"UNKNOWN orders in journal: {len(self.unknown_orders)}")
        for e in self.unknown_orders:
            out.append(f"  {e.client_order_id} leg={e.leg.value} attempt={e.attempt} position={e.position_id}")
        out.append("")
        out.append("Recent decision_audit_log (newest first):")
        for row_id, ts, source, passed, code, payload in self.recent_audit:
            out.append(f"  #{row_id} ts={ts} {source:<9} passed={int(passed)} code={code or '-':<26} {payload}")
        out.append("")
        out.append("VERDICT: " + ("HALT (trading would not start)" if self.would_halt else "RUN"))
        return "\n".join(out)


async def build_report(
    repo: SqliteStateRepository,
    rest: BinanceSpotRestClient,
    symbols: tuple[str, ...],
    filters: dict[str, SymbolFilters],
    audit_limit: int = 15,
    reserved: Mapping[str, Decimal] | None = None,
) -> ReconcileReport:
    rows: list[SymbolRow] = []
    corruption: str | None = None
    try:
        active = {p.symbol: p for p in await repo.get_active_positions()}
    except StateIntegrityError as exc:
        active, corruption = {}, str(exc)
    if corruption is None:
        for symbol in symbols:
            rows.append(await _classify(rest, symbol, active.get(symbol), filters[symbol], reserved or {}))
    unknown = await repo.list_orders_with_status(OrderStatus.UNKNOWN)
    recent = tuple(
        (rid, r.ts_ms, r.source.value, r.guardrails_passed, r.reject_code, r.payload_json)
        for rid, r in await repo.recent_audit(audit_limit)
    )
    return ReconcileReport(tuple(rows), unknown, recent, corruption)


async def _classify(
    rest: BinanceSpotRestClient,
    symbol: str,
    position: Position | None,
    filters: SymbolFilters,
    reserved: Mapping[str, Decimal],
) -> SymbolRow:
    open_ids = await rest.get_open_order_ids(symbol)
    balance = managed_balance(await rest.get_asset_balance(filters.base_asset), filters.base_asset, reserved)
    lookup, not_found = EntryLookup(EntryLookupStatus.NOT_QUERIED), 0
    if position is not None and position.state is PositionState.PENDING_BUY:
        cid = ids.client_order_id(position.strategy_id, symbol, position.signal_id, ids.Leg.ENTRY, 0)
        result = await rest.query_order(symbol, cid)
        if result.status in FINAL_STATUSES:
            lookup = EntryLookup(EntryLookupStatus.FINAL, await load_fills(rest, symbol, result))
        elif result.status is OrderStatus.NOT_FOUND:
            lookup, not_found = EntryLookup(EntryLookupStatus.NOT_FOUND), 1
        else:
            lookup = EntryLookup(EntryLookupStatus.STILL_OPEN)
    snapshot = SymbolSnapshot(
        symbol, tuple(OpenOrderView(c) for c in open_ids), balance, await rest.get_reference_price(symbol), lookup
    )
    if position is not None and position.state is PositionState.RECONCILE_MISMATCH:
        decision = ReconcileDecision(
            action=ReconcileAction.REQUIRES_OPERATOR, reason="RECONCILE_MISMATCH: resolve with `tcore reconcile --resolve`"
        )
    else:
        decision = reconcile(position, snapshot, filters, not_found)
    return SymbolRow(
        symbol=symbol,
        position_id=position.position_id if position else None,
        db_state=position.state.value if position else "-",
        net_qty=str(position.net_qty) if position else "-",
        exchange_balance=str(balance),
        own_open_orders=sum(1 for c in open_ids if ids.is_our_order(c)),
        action=decision.action.value,
        reason=decision.reason,
        halts=decision.halts,
    )


@dataclass(frozen=True)
class ResolveResult:
    position_id: str
    action: OperatorAction
    new_state: PositionState
    audit_id: int
    detail: str


async def resolve(
    *,
    repo: SqliteStateRepository,
    rest: BinanceSpotRestClient,
    clock: ClockPort,
    alerts: AlertPort,
    params: RiskParams,
    position_id: str,
    action: OperatorAction,
    force: bool = False,
    reserved: Mapping[str, Decimal] | None = None,
) -> ResolveResult:
    position = await repo.get_position(position_id)  # raises StateCorruptionError on state_hash mismatch
    if position is None:
        raise OperatorError(f"position {position_id} not found")
    if not position.verify_integrity():
        raise OperatorError(f"position {position_id} failed state_hash verification")
    if position.state is not PositionState.RECONCILE_MISMATCH:
        raise OperatorError(f"position is {position.state.value}; only RECONCILE_MISMATCH can be resolved by an operator")
    symbol = position.symbol
    filters = await rest.get_symbol_filters(symbol)
    own_open = [c for c in await rest.get_open_order_ids(symbol) if ids.is_our_order(c)]
    balance = managed_balance(await rest.get_asset_balance(filters.base_asset), filters.base_asset, reserved or {})
    reference = await rest.get_reference_price(symbol)
    now = clock.now_ms()
    evidence = {"balance": str(balance), "reference_price": str(reference), "own_open_orders": own_open, "forced": force}

    if action in (OperatorAction.CLOSE, OperatorAction.ABANDON):
        problems = []
        if own_open:
            problems.append(f"own open orders on exchange: {own_open}")
        if not is_dust(balance, reference, filters):
            problems.append(f"base balance {balance} {filters.base_asset} is not dust")
        if problems and not force:
            raise OperatorError("; ".join(problems) + " (fix on the exchange first, or pass --force)")
        event: fsm.Event = fsm.OperatorResolveClosed() if action is OperatorAction.CLOSE else fsm.OperatorResolveAbandoned()
        resolved = fsm.transition(position, event, now)
        await repo.update_position(resolved, position.version)
        audit_id = await _audit(repo, clock, position, action, evidence)
        return ResolveResult(position_id, action, resolved.state, audit_id, "; ".join(problems) or "exchange is flat")

    # PROTECT
    if own_open:
        raise OperatorError(f"own open orders on exchange: {own_open}; cancel them before re-protecting")
    net = floor_to_step(balance, filters.step_size)
    if is_dust(net, reference, filters):
        raise OperatorError(f"base balance {balance} is dust: nothing to protect, use CLOSE")
    journal = await repo.get_orders_for_position(position_id)
    used = [e.attempt for e in journal if e.leg is ids.Leg.PROTECT_OCO]
    attempt = max(used, default=-1) + 1
    if attempt > ids.MAX_ATTEMPT:
        raise OperatorError("all OCO attempts used for this position; sell manually and use CLOSE")
    prices = protection_prices(reference, params.stop_loss_pct, params.take_profit_pct, params.max_slippage_bps, filters)
    oco = ids.oco_client_order_ids(position.strategy_id, symbol, position.signal_id, attempt)
    intent = OrderIntent(
        client_order_id=oco.list_id,
        position_id=position_id,
        leg=ids.Leg.PROTECT_OCO,
        attempt=attempt,
        request_json=json.dumps(
            {
                "quantity": str(net),
                "take_profit": str(prices.take_profit_price),
                "stop": str(prices.stop_price),
                "stop_limit": str(prices.stop_limit_price),
                "operator": True,
            }
        ),
        created_at_ms=now,
    )
    protecting = fsm.transition(
        position, fsm.OperatorResolveReprotect(net, prices.stop_price, prices.take_profit_price, filters), now
    )
    await repo.update_position_with_intent(protecting, position.version, intent)
    audit_id = await _audit(repo, clock, position, action, {**evidence, "net_qty": str(net), "oco_attempt": attempt})
    coordinator = EngineCoordinator(repo, clock, alerts)
    settlement = RiskSettlementService(repo, rest, clock, coordinator, alerts)
    emergency = EmergencyCloseUseCase(repo, rest, clock, coordinator, alerts, settlement)
    protection = ProtectionService(repo, rest, clock, coordinator, emergency)
    final = await protection.submit(protecting, prices.stop_limit_price, filters)
    detail = f"OCO attempt {attempt}: TP {prices.take_profit_price} / SL {prices.stop_price} for {net}"
    if coordinator.is_halted:
        detail += f"; protection did not complete ({coordinator.halt_reason})"
    return ResolveResult(position_id, action, final.state, audit_id, detail)


async def _audit(
    repo: SqliteStateRepository, clock: ClockPort, position: Position, action: OperatorAction, evidence: dict[str, object]
) -> int:
    return await audit(
        repo,
        clock,
        AuditSource.OPERATOR,
        {
            "symbol": position.symbol,
            "position_id": position.position_id,
            "from_state": position.state.value,
            "state_hash": position.state_hash,
            "action": action.value,
            **evidence,
        },
        None,
    )


__all__ = ["OperatorAction", "OperatorError", "ReconcileReport", "ResolveResult", "build_report", "resolve"]
