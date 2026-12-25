"""Runtime wiring and lifecycle.

open():  config -> SQLite (pragmas verified) -> REST (time sync, exchangeInfo filters)
         -> use cases -> StartupReconcile. No market data is read before reconcile passes.
run():   if reconcile HALTED -> report + exit code 3. Otherwise two loops:
         - one WS bookTicker loop per symbol: tick -> ProcessTick.on_tick -> SignalSource -> entry;
           FeedStalled/FeedClosed -> DEGRADED (FEED:<SYM>), reconnect with exponential backoff
           + jitter, REST time resync, back to RUNNING only after a fresh tick;
         - protected-position sync loop every sync_interval_ms.
         A runtime HALT stops both loops; exit code 4.
stop:    request_stop() (SIGINT/SIGTERM) blocks new entries immediately, lets the loops finish
         the step in flight (a tick handler is never cancelled mid-request), waits for every
         per-symbol lock, then closes WS, REST session and SQLite.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import random
from collections.abc import Awaitable, Callable
from enum import IntEnum

from tcore.application.account_risk import AccountRiskGate
from tcore.application.coordinator import REASON_SHUTDOWN, EngineCoordinator, RuntimeStatus
from tcore.application.emergency_close import EmergencyCloseUseCase
from tcore.application.errors import ExchangeError, FeedClosedError, FeedStalledError
from tcore.application.ports import AlertPort, AlertSeverity, BookTick, ClockPort, SignalSourcePort
from tcore.application.process_tick import ProcessTickUseCase
from tcore.application.protection import ProtectionService
from tcore.application.risk_settlement import RiskSettlementService
from tcore.application.startup_reconcile import StartupReconcileUseCase
from tcore.application.strategy import BreakoutSignalSource
from tcore.domain.model import PositionState
from tcore.domain.quantize import SymbolFilters
from tcore.domain.reconcile import ReconcileDecision
from tcore.infrastructure.account_risk_repo import RiskLedgerError as LedgerError
from tcore.infrastructure.account_risk_repo import SqliteAccountRiskLedger
from tcore.infrastructure.alerts import LoggingAlertSink
from tcore.infrastructure.binance.rest import BinanceSpotRestClient
from tcore.infrastructure.binance.ws import BookTickerStream
from tcore.infrastructure.bounds import PydanticParamGate, to_risk_params
from tcore.infrastructure.clock import SystemClock
from tcore.infrastructure.rate_limit import RateLimitBudget, limits_from_exchange_info
from tcore.infrastructure.single_instance import SingleInstanceLock
from tcore.infrastructure.sqlite_repo import SqliteStateRepository
from tcore.presentation.settings import RuntimeSettings

log = logging.getLogger("tcore.runner")

INTERMEDIATE_STATES = frozenset(
    {PositionState.PENDING_BUY, PositionState.FILLED, PositionState.PROTECTING, PositionState.EMERGENCY_EXIT}
)


class ExitCode(IntEnum):
    OK = 0
    USAGE = 1
    CONFIG = 2
    HALTED_AT_START = 3
    HALTED_AT_RUNTIME = 4
    STARTUP_FAILED = 5


def feed_reason(symbol: str) -> str:
    return f"FEED:{symbol}"


def format_decisions(decisions: list[tuple[str, ReconcileDecision]]) -> str:
    if not decisions:
        return "  (no symbol reconciled)"
    return "\n".join(f"  {sym:<12} {d.action.value:<22} {d.reason}" for sym, d in decisions)


class Runner:
    def __init__(
        self,
        settings: RuntimeSettings,
        *,
        alerts: AlertPort | None = None,
        clock: ClockPort | None = None,
        signal_source: SignalSourcePort | None = None,
        rng: random.Random | None = None,
        stream_factory: Callable[[str], BookTickerStream] | None = None,
    ) -> None:
        self.settings = settings
        self.alerts: AlertPort = alerts or LoggingAlertSink()
        self.clock: ClockPort = clock or SystemClock()
        self.signals: SignalSourcePort = signal_source or BreakoutSignalSource(settings.breakout_window, settings.breakout_bps)
        self._rng = rng or random.Random()
        self._stream_factory = stream_factory or self._default_stream
        self._stop = asyncio.Event()
        self._opened = False
        self._instance_lock: SingleInstanceLock | None = None
        self.risk: AccountRiskGate | None = None
        self.repo: SqliteStateRepository | None = None
        self.rest: BinanceSpotRestClient | None = None
        self.coordinator: EngineCoordinator | None = None
        self.ticks: ProcessTickUseCase | None = None
        self.filters: dict[str, SymbolFilters] = {}
        self.decisions: list[tuple[str, ReconcileDecision]] = []
        self.reconnects: dict[str, int] = {}
        self.ticks_seen: dict[str, int] = {}

    # ---- lifecycle ----------------------------------------------------------------------------

    def _default_stream(self, symbol: str) -> BookTickerStream:
        return BookTickerStream(self.settings.ws_url, symbol, self.clock, read_timeout_s=self.settings.ws_read_timeout_s)

    async def open(self) -> RuntimeStatus:
        """Fail-fast initialisation + mandatory startup reconcile.

        Order matters (fail-closed): single-instance lock -> storage -> exchange ->
        rate budget -> risk ledger reconcile -> per-symbol reconcile. No market data
        is read before every gate has passed.
        """
        s = self.settings
        self._opened = True
        self._instance_lock = SingleInstanceLock(str(s.db_path))
        self._instance_lock.acquire()  # TCORE-AUD-1.7: a second process refuses instead of corrupting
        self.repo = SqliteStateRepository(s.db_path)
        await self.repo.initialize()  # opens and verifies WAL/synchronous=FULL pragmas
        self.rest = BinanceSpotRestClient(s.rest_url, s.api_key, s.api_secret, timeout_s=s.http_timeout_s)
        await self.rest.open()
        await self.rest.sync_time()
        self.filters = {sym: await self.rest.get_symbol_filters(sym) for sym in s.symbols}
        rate_limits = await self.rest.get_rate_limits()  # TCORE-AUD-1.2: fail-closed on missing limits
        weight_limits = limits_from_exchange_info(rate_limits, "REQUEST_WEIGHT")
        order_limits = limits_from_exchange_info(rate_limits, "ORDERS")
        if not weight_limits or not order_limits:
            raise ExchangeError("exchangeInfo did not publish REQUEST_WEIGHT/ORDERS limits; refusing to trade blind")
        self.rest.rate_budget = RateLimitBudget(weight_limits=weight_limits, order_limits=order_limits)
        params = to_risk_params(s.params)
        self.risk = AccountRiskGate(
            SqliteAccountRiskLedger(self.repo.execute_read, self.repo.execute_write), s.risk_limits_or_fail()
        )
        self.coordinator = EngineCoordinator(self.repo, self.clock, self.alerts, rate_budget=self.rest.rate_budget)
        settlement = RiskSettlementService(self.repo, self.rest, self.clock, self.coordinator, self.alerts)
        emergency = EmergencyCloseUseCase(self.repo, self.rest, self.clock, self.coordinator, self.alerts, settlement)
        protection = ProtectionService(self.repo, self.rest, self.clock, self.coordinator, emergency)
        self.ticks = ProcessTickUseCase(
            s.strategy_id,
            self.repo,
            self.rest,
            self.clock,
            self.coordinator,
            self.alerts,
            PydanticParamGate(s.bounds),
            params,
            self.filters,
            protection,
            self.risk,
            settlement,
        )
        await self._risk_reconcile()
        if self.coordinator.is_halted:
            return self.coordinator.status  # HALTED_AT_START exit path (code 3)
        reconciler = StartupReconcileUseCase(
            s.symbols,
            self.repo,
            self.rest,
            self.clock,
            self.coordinator,
            self.filters,
            params,
            protection,
            emergency,
            settlement,
            reserved=s.reserved_balances,
        )
        status = await reconciler.run()
        self.decisions = reconciler.decisions
        log.info("startup reconcile: %s\n%s", status.value, format_decisions(self.decisions))
        return status

    async def _risk_reconcile(self) -> None:
        """Free orphan/ABANDONED reservations; refuse to start on unsettled terminal ones."""
        assert self.risk is not None and self.coordinator is not None
        quote_assets = sorted({self.filters[sym].quote_asset for sym in self.settings.symbols})
        try:
            released = await self.risk.reconcile_startup(quote_assets, self.clock.now_ms())
        except LedgerError as exc:
            await self.coordinator.halt("RISK_LEDGER", str(exc))
            raise
        if released:
            log.info("risk reconcile: released orphan reservations %s", released)

    async def run(self) -> ExitCode:
        try:
            status = await self.open()
        except BaseException as exc:
            log.critical("startup failed: %s: %s", type(exc).__name__, exc)
            await self.alerts.alert(AlertSeverity.CRITICAL, "STARTUP_FAILED", f"{type(exc).__name__}: {exc}")
            await self.close()
            if isinstance(exc, (KeyboardInterrupt, asyncio.CancelledError)):
                raise
            return ExitCode.STARTUP_FAILED
        if status is RuntimeStatus.HALTED_NEEDS_RECONCILE:
            assert self.coordinator is not None
            log.critical(
                "trading NOT started: %s. Run `tcore reconcile --show` and follow the runbook.",
                self.coordinator.halt_reason,
            )
            await self.close()
            return ExitCode.HALTED_AT_START
        tasks = [asyncio.create_task(self._ws_loop(sym), name=f"ws:{sym}") for sym in self.settings.symbols]
        tasks.append(asyncio.create_task(self._sync_loop(), name="sync"))
        await self._stop.wait()
        await self._drain(tasks)
        halted = self.coordinator is not None and self.coordinator.is_halted
        await self.close()
        return ExitCode.HALTED_AT_RUNTIME if halted else ExitCode.OK

    def request_stop(self) -> None:
        """Signal-safe: forbid new entries now, ask loops to finish their current step."""
        if self.coordinator is not None and not self.coordinator.is_halted:
            self.coordinator.add_reason(REASON_SHUTDOWN)
        self._stop.set()

    @property
    def stopping(self) -> bool:
        return self._stop.is_set()

    def _should_exit(self) -> bool:
        """Re-read on every call: stop/halt can change across any await (signal handler, other loop)."""
        return self._stop.is_set() or (self.coordinator is not None and self.coordinator.is_halted)

    async def _drain(self, tasks: list[asyncio.Task[None]]) -> None:
        _, pending = await asyncio.wait(tasks, timeout=self.settings.shutdown_grace_s)
        for t in pending:
            log.error("task %s did not finish within %.1fs grace, cancelling", t.get_name(), self.settings.shutdown_grace_s)
            t.cancel()
        results = await asyncio.gather(*tasks, return_exceptions=True)
        for t, result in zip(tasks, results, strict=True):
            if isinstance(result, BaseException) and not isinstance(result, asyncio.CancelledError):
                log.error("task %s ended with %r", t.get_name(), result)
        if self.coordinator is not None:
            for lock in self.coordinator.all_locks():
                async with lock:  # wait for any in-flight intent/HTTP POST to complete
                    pass

    async def close(self) -> None:
        if self.rest is not None:
            await self.rest.close()
            self.rest = None
        if self.repo is not None:
            await self.repo.close()
            self.repo = None
        if self._instance_lock is not None:
            self._instance_lock.release()
            self._instance_lock = None

    # ---- loops ----------------------------------------------------------------------------------

    def _backoff_ms(self, attempt: int) -> int:
        cap = min(self.settings.reconnect_max_ms, self.settings.reconnect_base_ms * (2 ** min(attempt - 1, 20)))
        return int(cap * self._rng.uniform(0.5, 1.0))  # exponential backoff, "equal jitter"

    async def _sleep_or_stop(self, ms: int) -> bool:
        """True if stop was requested while waiting."""
        try:
            await asyncio.wait_for(self._stop.wait(), timeout=ms / 1000)
        except TimeoutError:
            return False
        return True

    async def _next_or_stop(self, stream: BookTickerStream, stop_waiter: asyncio.Task[bool]) -> BookTick | None:
        recv = asyncio.ensure_future(stream.next_tick())
        done, _ = await asyncio.wait({recv, stop_waiter}, return_when=asyncio.FIRST_COMPLETED)
        if recv in done:
            return recv.result()
        recv.cancel()  # only the socket read is cancelled, never a tick handler
        with contextlib.suppress(asyncio.CancelledError, FeedClosedError, FeedStalledError):
            await recv
        return None

    async def _ws_loop(self, symbol: str) -> None:
        assert self.coordinator is not None and self.ticks is not None and self.rest is not None
        coord, ticks, rest = self.coordinator, self.ticks, self.rest
        attempt = 0
        stop_waiter = asyncio.ensure_future(self._stop.wait())
        try:
            while not self._should_exit():
                stream = self._stream_factory(symbol)
                resync_pending = attempt > 0
                try:
                    await stream.open()
                    while not self._should_exit():
                        tick = await self._next_or_stop(stream, stop_waiter)
                        if tick is None:
                            break
                        if resync_pending:
                            await rest.sync_time()  # clock may have drifted while we were disconnected
                            resync_pending = False
                        attempt = 0
                        self.ticks_seen[symbol] = self.ticks_seen.get(symbol, 0) + 1
                        if await ticks.on_tick(tick):
                            coord.clear_reason(feed_reason(symbol))
                            signal = self.signals.on_tick(tick)
                            if signal is not None and not self.stopping:
                                await self._guarded(symbol, ticks.on_entry_signal(signal))
                except (FeedStalledError, FeedClosedError) as exc:
                    coord.add_reason(feed_reason(symbol))
                    log.warning("feed %s lost: %s", symbol, exc)
                except ExchangeError as exc:
                    await coord.handle_error(exc, rest)
                finally:
                    await stream.close()
                if self._should_exit():
                    break
                attempt += 1
                self.reconnects[symbol] = self.reconnects.get(symbol, 0) + 1
                delay = self._backoff_ms(attempt)
                log.info("reconnecting %s in %d ms (attempt %d)", symbol, delay, attempt)
                if await self._sleep_or_stop(delay):
                    break
        finally:
            stop_waiter.cancel()
            if coord.is_halted:
                self._stop.set()

    async def _sync_loop(self) -> None:
        assert self.coordinator is not None and self.ticks is not None and self.repo is not None
        coord, ticks, repo = self.coordinator, self.ticks, self.repo
        while not self._should_exit():
            if await self._sleep_or_stop(self.settings.sync_interval_ms):
                break
            try:
                protected = [p.symbol for p in await repo.get_active_positions() if p.state is PositionState.PROTECTED_SL_TP]
            except BaseException as exc:
                await coord.handle_error(exc, self._rest())
                break
            for symbol in protected:
                if self._should_exit():
                    break
                await self._guarded(symbol, ticks.sync_protected(symbol))
            await coord.refresh()
        if coord.is_halted:
            self._stop.set()

    def _rest(self) -> BinanceSpotRestClient:
        assert self.rest is not None
        return self.rest

    async def _guarded(self, symbol: str, step: Awaitable[object]) -> None:
        """Run one use-case step; route errors through the coordinator policy (fail-closed)."""
        assert self.coordinator is not None and self.repo is not None
        try:
            await step
        except asyncio.CancelledError:
            raise
        except BaseException as exc:
            log.error("%s: %s: %s", symbol, type(exc).__name__, exc)
            await self.coordinator.handle_error(exc, self._rest())
            if not self.coordinator.is_halted:
                try:
                    stuck = [
                        p for p in await self.repo.get_active_positions() if p.symbol == symbol and p.state in INTERMEDIATE_STATES
                    ]
                except BaseException as read_exc:
                    await self.coordinator.halt("STORAGE_FAILURE", f"{type(read_exc).__name__}: {read_exc}")
                    return
                if stuck:
                    # an interrupted entry/protection must be finished by the startup reconcile, not ad hoc
                    await self.coordinator.halt(
                        "INTERMEDIATE_STATE_AFTER_ERROR", f"{symbol} left in {stuck[0].state.value} after {type(exc).__name__}"
                    )
        if self.coordinator.is_halted:
            self._stop.set()
