"""Fake ports and a harness wiring real SqliteStateRepository (tmp_path) with fake exchange/clock/alerts."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path
from typing import Any, TypeVar

from tcore.application.account_risk import AccountRiskGate, RiskLimits
from tcore.application.coordinator import EngineCoordinator
from tcore.application.emergency_close import EmergencyCloseUseCase
from tcore.application.errors import ParamRejectedError
from tcore.application.ports import (
    AlertSeverity,
    BookTick,
    CancelOutcome,
    OcoResult,
    OrderIntent,
    OrderResult,
    OrderStatus,
    OrderStatusUpdate,
    RiskParams,
    RiskReservation,
)
from tcore.application.process_tick import ProcessTickUseCase
from tcore.application.protection import ProtectionService
from tcore.application.risk_settlement import RiskSettlementService
from tcore.application.startup_reconcile import StartupReconcileUseCase
from tcore.domain import ids
from tcore.domain.model import Position, PositionState
from tcore.domain.quantize import Fill, SymbolFilters
from tcore.infrastructure.account_risk_repo import SqliteAccountRiskLedger
from tcore.infrastructure.sqlite_repo import SqliteStateRepository

T = TypeVar("T")
STRATEGY = "moonstrike"
SYMBOL = "BTCUSDT"
T0 = 1_700_000_000_000

FILTERS = SymbolFilters(
    symbol=SYMBOL,
    base_asset="BTC",
    quote_asset="USDT",
    step_size=Decimal("0.00001"),
    tick_size=Decimal("0.01"),
    min_qty=Decimal("0.00001"),
    min_notional=Decimal("5"),
)
PARAMS = RiskParams(
    max_order_notional=Decimal("100"),
    stop_loss_pct=Decimal("1"),
    take_profit_pct=Decimal("2"),
    max_slippage_bps=Decimal("10"),
    max_tick_age_ms=Decimal("1000"),
)
# Generous account-risk limits: harness tests exercise mechanics, not the gate.
# Gate-blocking behaviour is tested explicitly in test_account_risk_gate.py.
RISK_LIMITS = RiskLimits(
    max_account_exposure_quote=Decimal("100000"),
    max_daily_loss_quote=Decimal("100000"),
    max_open_positions=50,
)
ENTRY_PRICE = Decimal("60000")


def run(coro: Awaitable[T]) -> T:
    return asyncio.run(coro)  # type: ignore[arg-type]


def fill(qty: str, price: str = "60000", commission: str = "0", asset: str = "USDT") -> Fill:
    return Fill(Decimal(qty), Decimal(price), Decimal(commission), asset)


def cid(signal: str, leg: ids.Leg, attempt: int = 0) -> str:
    return ids.client_order_id(STRATEGY, SYMBOL, signal, leg, attempt)


def oco_ids(signal: str) -> ids.OcoClientOrderIds:
    return ids.oco_client_order_ids(STRATEGY, SYMBOL, signal, 0)


class FakeClock:
    """Wall (t) and monotonic (m) domains; both advance with sleep/advance (tests never mix them)."""

    def __init__(self, start: int = T0) -> None:
        self.t = start
        self.m = start
        self.sleeps: list[int] = []

    def now_ms(self) -> int:
        return self.t

    def monotonic_ms(self) -> int:
        return self.m

    async def sleep_ms(self, ms: int) -> None:
        self.sleeps.append(ms)
        self.t += ms
        self.m += ms

    def advance(self, ms: int) -> None:
        self.t += ms
        self.m += ms

    def advance_wall_only(self, ms: int) -> None:
        """Simulate a CLOCK_REALTIME step: wall moves, monotonic does not."""
        self.t += ms


class FakeAlerts:
    def __init__(self) -> None:
        self.sent: list[tuple[AlertSeverity, str, str]] = []

    async def alert(self, severity: AlertSeverity, code: str, message: str) -> None:
        self.sent.append((severity, code, message))

    def codes(self) -> list[str]:
        return [c for _, c, _ in self.sent]


class FakeGate:
    def check(self, raw: Mapping[str, Any]) -> RiskParams:
        if raw.get("reject"):
            raise ParamRejectedError("max_order_notional above envelope")
        return PARAMS


@dataclass
class Landed:
    """The order reaches the exchange, then the response is lost (timeout)."""

    result: OrderResult
    error: Exception


def not_found(c: str) -> OrderResult:
    return OrderResult(c, None, OrderStatus.NOT_FOUND, Decimal(0))


@dataclass
class FakeExchange:
    orders: dict[str, OrderResult] = field(default_factory=dict)
    open_ids: set[str] = field(default_factory=set)
    balances: dict[str, Decimal] = field(default_factory=dict)
    reference_price: Decimal = Decimal("60000")
    fills_by_id: dict[str, tuple[Fill, ...]] = field(default_factory=dict)
    script: dict[str, list[Any]] = field(default_factory=dict)
    query_script: dict[str, list[OrderResult]] = field(default_factory=dict)
    calls: list[tuple[str, tuple[Any, ...]]] = field(default_factory=list)
    on_place: Callable[[str, str], Awaitable[None]] | None = None

    def _next(self, method: str) -> Any:
        queue = self.script.get(method)
        if not queue:
            raise AssertionError(f"unexpected call {method}")
        return queue.pop(0)

    def _apply(self, item: Any) -> Any:
        if isinstance(item, Landed):
            self._land(item.result)
            raise item.error
        if isinstance(item, Exception):
            raise item
        if isinstance(item, OrderResult):
            self._land(item)
        return item

    def _land(self, r: OrderResult) -> None:
        self.orders[r.client_order_id] = OrderResult(r.client_order_id, r.exchange_order_id, r.status, r.executed_qty)
        if r.fills and r.exchange_order_id:
            self.fills_by_id[r.exchange_order_id] = r.fills

    def _default_fills(self, exchange_order_id: str | None, qty: Decimal, price: Decimal) -> None:
        """Mirror the real contract: an executed order always has /myTrades fills.
        Explicit fills_by_id entries win over the defaults."""
        if exchange_order_id and qty > 0 and exchange_order_id not in self.fills_by_id:
            self.fills_by_id[exchange_order_id] = (fill(str(qty), str(price)),)

    def count(self, method: str) -> int:
        return sum(1 for m, _ in self.calls if m == method)

    def args(self, method: str) -> list[tuple[Any, ...]]:
        return [a for m, a in self.calls if m == method]

    async def sync_time(self) -> int:
        self.calls.append(("sync_time", ()))
        return 0

    async def get_reference_price(self, symbol: str) -> Decimal:
        self.calls.append(("get_reference_price", (symbol,)))
        return self.reference_price

    async def get_symbol_filters(self, symbol: str) -> SymbolFilters:
        return FILTERS

    async def place_entry_ioc(self, symbol: str, client_order_id: str, quantity: Decimal, limit_price: Decimal) -> OrderResult:
        self.calls.append(("place_entry_ioc", (symbol, client_order_id, quantity, limit_price)))
        if self.on_place:
            await self.on_place("ENTRY", client_order_id)
        result = self._apply(self._next("place_entry_ioc"))
        if isinstance(result, OrderResult):
            self._default_fills(result.exchange_order_id, result.executed_qty, limit_price)
        return result

    async def place_market_sell(self, symbol: str, client_order_id: str, quantity: Decimal) -> OrderResult:
        self.calls.append(("place_market_sell", (symbol, client_order_id, quantity)))
        if self.on_place:
            await self.on_place("EMERGENCY", client_order_id)
        result = self._apply(self._next("place_market_sell"))
        if isinstance(result, OrderResult):
            self._default_fills(result.exchange_order_id, result.executed_qty, self.reference_price)
        return result

    async def place_protective_oco(
        self,
        symbol: str,
        oco_ids: ids.OcoClientOrderIds,
        quantity: Decimal,
        take_profit_price: Decimal,
        stop_price: Decimal,
        stop_limit_price: Decimal,
    ) -> OcoResult:
        self.calls.append(("place_protective_oco", (symbol, oco_ids, quantity, take_profit_price, stop_price, stop_limit_price)))
        item = self._next("place_protective_oco")
        if isinstance(item, Exception):
            raise item
        self.open_ids |= {oco_ids.take_profit_id, oco_ids.stop_loss_id}
        for leg_id, eid in ((oco_ids.take_profit_id, "tp-1"), (oco_ids.stop_loss_id, "sl-1")):
            self.orders[leg_id] = OrderResult(leg_id, eid, OrderStatus.ACKED, Decimal(0))
        # default fills for both legs at their trigger prices (override via fills_by_id)
        self._default_fills("tp-1", quantity, take_profit_price)
        self._default_fills("sl-1", quantity, stop_price)
        return item

    async def query_order(self, symbol: str, client_order_id: str) -> OrderResult:
        self.calls.append(("query_order", (symbol, client_order_id)))
        queue = self.query_script.get(client_order_id)
        if queue:
            return queue.pop(0)
        return self.orders.get(client_order_id, not_found(client_order_id))

    async def get_order_fills(self, symbol: str, exchange_order_id: str) -> tuple[Fill, ...]:
        self.calls.append(("get_order_fills", (symbol, exchange_order_id)))
        return self.fills_by_id.get(exchange_order_id, ())

    async def cancel_order(self, symbol: str, client_order_id: str) -> CancelOutcome:
        raise AssertionError("cancel not expected")

    async def get_open_order_ids(self, symbol: str) -> tuple[str, ...]:
        self.calls.append(("get_open_order_ids", (symbol,)))
        item = self.script.get("get_open_order_ids")
        if item:
            r = item.pop(0)
            if isinstance(r, Exception):
                raise r
        return tuple(sorted(self.open_ids))

    async def get_asset_balance(self, asset: str) -> Decimal:
        self.calls.append(("get_asset_balance", (asset,)))
        return self.balances.get(asset, Decimal(0))


@dataclass
class Env:
    repo: SqliteStateRepository
    exchange: FakeExchange
    clock: FakeClock
    alerts: FakeAlerts
    coordinator: EngineCoordinator
    emergency: EmergencyCloseUseCase
    protection: ProtectionService
    ticks: ProcessTickUseCase
    db_path: Path
    risk: AccountRiskGate
    settlement: RiskSettlementService

    def reconciler(self) -> StartupReconcileUseCase:
        return StartupReconcileUseCase(
            [SYMBOL],
            self.repo,
            self.exchange,
            self.clock,
            self.coordinator,
            {SYMBOL: FILTERS},
            PARAMS,
            self.protection,
            self.emergency,
            self.settlement,
        )

    async def start_running(self) -> None:
        self.coordinator.begin_reconcile()
        self.coordinator.finish_reconcile()

    def tick(self, ask: str = "60000", bid: str = "59999.99", age_ms: int = 0, update_id: int = 1) -> BookTick:
        return BookTick(
            SYMBOL, update_id, Decimal(bid), Decimal("1"), Decimal(ask), Decimal("1"), self.clock.monotonic_ms() - age_ms
        )

    async def audits(self) -> list[tuple[str, int, str | None, str]]:
        def read() -> list[tuple[str, int, str | None, str]]:
            import sqlite3

            c = sqlite3.connect(self.db_path)
            try:
                return [
                    (r[0], r[1], r[2], r[3])
                    for r in c.execute(
                        "SELECT source, guardrails_passed, reject_code, payload_json FROM decision_audit_log ORDER BY id"
                    )
                ]
            finally:
                c.close()

        return await asyncio.to_thread(read)

    async def journal(self, position: Position) -> dict[str, Any]:
        return {e.client_order_id: e for e in await self.repo.get_orders_for_position(position.position_id)}

    async def active(self) -> Position | None:
        found = [p for p in await self.repo.get_active_positions() if p.symbol == SYMBOL]
        return found[0] if found else None


async def make_env(tmp_path: Path) -> Env:
    db = tmp_path / "tcore.sqlite"
    repo = SqliteStateRepository(db)
    await repo.initialize()
    exchange = FakeExchange()
    clock = FakeClock()
    alerts = FakeAlerts()
    coordinator = EngineCoordinator(repo, clock, alerts)
    ledger = SqliteAccountRiskLedger(repo.execute_read, repo.execute_write)
    risk = AccountRiskGate(ledger, RISK_LIMITS)
    settlement = RiskSettlementService(repo, exchange, clock, coordinator, alerts)
    emergency = EmergencyCloseUseCase(repo, exchange, clock, coordinator, alerts, settlement)
    protection = ProtectionService(repo, exchange, clock, coordinator, emergency)
    ticks = ProcessTickUseCase(
        STRATEGY, repo, exchange, clock, coordinator, alerts, FakeGate(), PARAMS, {SYMBOL: FILTERS}, protection, risk, settlement
    )
    return Env(repo, exchange, clock, alerts, coordinator, emergency, protection, ticks, db, risk, settlement)


async def persist_chain(env: Env, chain: list[Position], entry_exchange_id: str | None = "1001") -> Position:
    """Store a domain transition chain (first = PENDING_BUY) with its ENTRY intent, journal
    and the OPEN risk reservation, mirroring the production atomic entry commit."""
    first = chain[0]
    entry_cid = cid(first.signal_id, ids.Leg.ENTRY)
    await env.repo.insert_position_with_intent(
        first,
        OrderIntent(entry_cid, first.position_id, ids.Leg.ENTRY, 0, "{}", T0),
        risk=RiskReservation(first.position_id, FILTERS.quote_asset, ENTRY_NOTIONAL, T0),
    )
    prev = first
    for nxt in chain[1:]:
        if nxt.state is PositionState.PROTECTING:
            # production invariant: PROTECTING is always written together with the OCO intent
            oco = ids.oco_client_order_ids(STRATEGY, SYMBOL, nxt.signal_id, 0)
            await env.repo.update_position_with_intent(
                nxt, prev.version, OrderIntent(oco.list_id, nxt.position_id, ids.Leg.PROTECT_OCO, 0, "{}", T0)
            )
        else:
            await env.repo.update_position(nxt, prev.version)
        prev = nxt
    if len(chain) > 1 and entry_exchange_id is not None:
        await env.repo.update_order_status(
            OrderStatusUpdate(entry_cid, OrderStatus.FILLED, entry_exchange_id, first_net(chain), None, T0)
        )
        # the real contract: a FILLED order always has /myTrades fills; register the
        # default entry fills so settlement can compute P&L (override via fills_by_id)
        env.exchange._default_fills(entry_exchange_id, first_net(chain), ENTRY_PRICE)
    return prev


def first_net(chain: list[Position]) -> Decimal:
    return chain[1].net_qty


# Nominal reserved notional for harness chains (generous limits never block on it).
ENTRY_NOTIONAL = Decimal("20")


async def record(
    env: Env,
    position: Position,
    c: str,
    leg: ids.Leg,
    attempt: int,
    status: OrderStatus,
    executed: str = "0",
    exchange_id: str | None = None,
) -> None:
    await env.repo.record_order_intent(OrderIntent(c, position.position_id, leg, attempt, "{}", T0))
    if status is not OrderStatus.INTENT:
        await env.repo.update_order_status(OrderStatusUpdate(c, status, exchange_id, Decimal(executed), None, T0))
