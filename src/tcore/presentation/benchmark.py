"""Spike S2: latency of the durable write-ahead path on the local disk.

(a) fsync    : one `update_position_with_intent` commit (FILLED -> PROTECTING + OCO INTENT),
               BEGIN IMMEDIATE ... COMMIT with journal_mode=WAL, synchronous=FULL.
(b) hot path : tick arrives -> freshness -> ParamGate (Pydantic) -> runtime/position gates ->
               PENDING_BUY + ENTRY INTENT + audit in one commit -> the moment the signed
               HTTP request for the LIMIT IOC is about to be built (network excluded).

Real SqliteStateRepository on the given path, real BinanceSpotRestClient against the
in-process SimExchange (localhost), real ProcessTickUseCase. Timer: perf_counter_ns.
The sim book is priced above the IOC cap, so every entry expires and frees the slot.
"""

from __future__ import annotations

import json
import math
import os
import platform
import sqlite3
import time
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from decimal import Decimal
from pathlib import Path

from tcore.application.account_risk import AccountRiskGate, RiskLimits
from tcore.application.coordinator import EngineCoordinator
from tcore.application.emergency_close import EmergencyCloseUseCase
from tcore.application.ports import BookTick, EntrySignal, OrderIntent, OrderResult
from tcore.application.process_tick import ProcessTickUseCase
from tcore.application.protection import ProtectionService
from tcore.application.risk_settlement import RiskSettlementService
from tcore.domain import fsm, ids
from tcore.domain.model import PositionState, new_pending_position
from tcore.domain.quantize import Fill
from tcore.infrastructure.account_risk_repo import SqliteAccountRiskLedger
from tcore.infrastructure.alerts import LoggingAlertSink
from tcore.infrastructure.binance.rest import BinanceSpotRestClient
from tcore.infrastructure.bounds import PydanticParamGate, parse_param_bounds, parse_param_proposal, to_risk_params
from tcore.infrastructure.clock import SystemClock
from tcore.infrastructure.sqlite_repo import SqliteStateRepository
from tcore.sim.exchange import SimExchange, serve

SYMBOL = "BTCUSDT"
STRATEGY = "bench"
KEY = "benchkey" + "K" * 40
SECRET = "benchsecret" + "S" * 40
BOUNDS_RAW = {
    "max_order_notional": ["10", "50"],
    "stop_loss_pct": ["0.5", "3"],
    "take_profit_pct": ["0.5", "6"],
    "max_slippage_bps": ["5", "30"],
    "max_tick_age_ms": ["500", "1500"],
}
PARAMS_RAW = {
    "max_order_notional": "20",
    "stop_loss_pct": "1.5",
    "take_profit_pct": "3",
    "max_slippage_bps": "10",
    "max_tick_age_ms": "1000",
}
HIST_EDGES_US = (50, 100, 250, 500, 1_000, 2_500, 5_000, 10_000, 25_000, 50_000, 100_000)
BENCH_RISK_LIMITS = RiskLimits(
    max_account_exposure_quote=Decimal("100000"),
    max_daily_loss_quote=Decimal("100000"),
    max_open_positions=50,
)


@dataclass(frozen=True)
class Percentiles:
    n: int
    min_us: float
    p50_us: float
    p95_us: float
    p99_us: float
    max_us: float
    mean_us: float


def percentiles(samples_ns: Sequence[int]) -> Percentiles:
    """Nearest-rank percentiles (no interpolation: every reported value was actually observed)."""
    if not samples_ns:
        raise ValueError("no samples")
    xs = sorted(samples_ns)

    def rank(p: float) -> float:
        return xs[max(0, math.ceil(p / 100 * len(xs)) - 1)] / 1000

    return Percentiles(len(xs), xs[0] / 1000, rank(50), rank(95), rank(99), xs[-1] / 1000, sum(xs) / len(xs) / 1000)


def histogram(samples_ns: Sequence[int], edges_us: Sequence[int] = HIST_EDGES_US) -> list[tuple[str, int]]:
    rows: list[tuple[str, int]] = []
    lo = 0
    for hi in edges_us:
        rows.append((f"{lo:>6}-{hi:<6}us", sum(1 for s in samples_ns if lo * 1000 <= s < hi * 1000)))
        lo = hi
    rows.append((f"{lo:>6}+      us", sum(1 for s in samples_ns if s >= lo * 1000)))
    return rows


@dataclass(frozen=True)
class BenchResult:
    iterations: int
    warmup: int
    db_path: str
    sqlite_version: str
    platform: str
    fsync: Percentiles
    hot_path: Percentiles
    fsync_hist: list[tuple[str, int]]
    hot_path_hist: list[tuple[str, int]]
    wall_s: float

    def to_json(self) -> str:
        return json.dumps(asdict(self), indent=2)

    def render(self) -> str:
        def row(name: str, p: Percentiles) -> str:
            return (
                f"{name:<34} {p.n:>5} {p.p50_us / 1000:>9.3f} {p.p95_us / 1000:>9.3f} "
                f"{p.p99_us / 1000:>9.3f} {p.max_us / 1000:>9.3f} {p.mean_us / 1000:>9.3f}"
            )

        lines = [
            f"S2 benchmark  iterations={self.iterations} (+{self.warmup} warmup)  sqlite={self.sqlite_version}",
            f"db={self.db_path}",
            f"host={self.platform}  wall={self.wall_s:.2f}s",
            "",
            f"{'metric (milliseconds)':<34} {'n':>5} {'p50':>9} {'p95':>9} {'p99':>9} {'max':>9} {'mean':>9}",
            row("(a) fsync commit (intent tx)", self.fsync),
            row("(b) hot path tick->request", self.hot_path),
        ]
        for title, hist in (("(a) fsync histogram", self.fsync_hist), ("(b) hot path histogram", self.hot_path_hist)):
            lines.append("")
            lines.append(title)
            peak = max((c for _, c in hist), default=0) or 1
            for label, count in hist:
                if count:
                    lines.append(f"  {label} {count:>6}  {'#' * max(1, round(40 * count / peak))}")
        return "\n".join(lines)


class _MarkingRestClient(BinanceSpotRestClient):
    """Records perf_counter_ns at the moment the entry request is issued."""

    mark_ns: int = 0

    async def place_entry_ioc(self, symbol: str, client_order_id: str, quantity: Decimal, limit_price: Decimal) -> OrderResult:
        self.mark_ns = time.perf_counter_ns()
        return await super().place_entry_ioc(symbol, client_order_id, quantity, limit_price)


async def run_benchmark(iterations: int, db_path: Path, warmup: int = 20) -> BenchResult:
    if iterations < 1 or warmup < 0:
        raise ValueError("iterations must be >= 1 and warmup >= 0")
    db_path = Path(db_path)
    if db_path.exists():
        raise FileExistsError(f"{db_path} exists; the benchmark needs a fresh database file")
    db_path.parent.mkdir(parents=True, exist_ok=True)
    started = time.perf_counter()
    sim = SimExchange(KEY, SECRET, balances={"USDT": Decimal("100000000"), "BTC": Decimal(0)})
    await sim.set_book(SYMBOL, Decimal("60999.99"), Decimal("61000.00"), broadcast=False)
    bounds = parse_param_bounds(BOUNDS_RAW)
    params = to_risk_params(parse_param_proposal(PARAMS_RAW, bounds))
    clock = SystemClock()
    alerts = LoggingAlertSink()
    repo = SqliteStateRepository(db_path)
    await repo.initialize()
    fsync_ns: list[int] = []
    hot_ns: list[int] = []
    try:
        async with serve(sim) as ep:
            rest = _MarkingRestClient(ep.rest_url, KEY, SECRET, timeout_s=5.0)
            await rest.open()
            try:
                await rest.sync_time()
                filters = await rest.get_symbol_filters(SYMBOL)
                coordinator = EngineCoordinator(repo, clock, alerts)
                coordinator.begin_reconcile()
                coordinator.finish_reconcile()
                risk = AccountRiskGate(SqliteAccountRiskLedger(repo.execute_read, repo.execute_write), BENCH_RISK_LIMITS)
                settlement = RiskSettlementService(repo, rest, clock, coordinator, alerts)
                emergency = EmergencyCloseUseCase(repo, rest, clock, coordinator, alerts, settlement)
                protection = ProtectionService(repo, rest, clock, coordinator, emergency)
                ticks = ProcessTickUseCase(
                    STRATEGY,
                    repo,
                    rest,
                    clock,
                    coordinator,
                    alerts,
                    PydanticParamGate(bounds),
                    params,
                    {SYMBOL: filters},
                    protection,
                    risk,
                    settlement,
                )
                # (a) isolated fsync of the protection intent transaction
                for i in range(warmup + iterations):
                    p = new_pending_position(STRATEGY, SYMBOL, f"a{i}", clock.now_ms())
                    cid = ids.client_order_id(STRATEGY, SYMBOL, p.signal_id, ids.Leg.ENTRY, 0)
                    await repo.insert_position_with_intent(
                        p, OrderIntent(cid, p.position_id, ids.Leg.ENTRY, 0, "{}", clock.now_ms())
                    )
                    filled = fsm.transition(
                        p,
                        fsm.EntryResolved((Fill(Decimal("0.00033"), Decimal("60000"), Decimal(0), "USDT"),), filters),
                        clock.now_ms(),
                    )
                    await repo.update_position(filled, p.version)
                    protecting = fsm.transition(
                        filled, fsm.ProtectionSubmitted(Decimal("59100.00"), Decimal("61800.00"), filters), clock.now_ms()
                    )
                    oco = ids.oco_client_order_ids(STRATEGY, SYMBOL, p.signal_id, 0)
                    intent = OrderIntent(oco.list_id, p.position_id, ids.Leg.PROTECT_OCO, 0, "{}", clock.now_ms())
                    t0 = time.perf_counter_ns()
                    await repo.update_position_with_intent(protecting, filled.version, intent)
                    t1 = time.perf_counter_ns()
                    if i >= warmup:
                        fsync_ns.append(t1 - t0)
                    await repo.update_position(fsm.transition(protecting, fsm.ExitFilled(), clock.now_ms()), protecting.version)
                # (b) full internal hot path, network excluded
                for i in range(warmup + iterations):
                    rest.mark_ns = 0
                    t0 = time.perf_counter_ns()
                    tick = BookTick(
                        SYMBOL,
                        i + 1,
                        Decimal("59999.99"),
                        Decimal("1"),
                        Decimal("60000.00"),
                        Decimal("1"),
                        clock.monotonic_ms(),
                    )
                    await ticks.on_tick(tick)
                    pos = await ticks.on_entry_signal(EntrySignal(SYMBOL, f"b{i}", PARAMS_RAW))
                    if rest.mark_ns == 0 or pos is None or pos.state is not PositionState.ABANDONED:
                        raise RuntimeError(f"benchmark iteration {i} did not reach the exchange as expected: {pos}")
                    if i >= warmup:
                        hot_ns.append(rest.mark_ns - t0)
            finally:
                await rest.close()
    finally:
        await repo.close()
    return BenchResult(
        iterations=iterations,
        warmup=warmup,
        db_path=str(db_path.resolve()),
        sqlite_version=sqlite3.sqlite_version,
        platform=(
            f"{platform.system()} {platform.release()} {platform.machine()} py{platform.python_version()} cpus={os.cpu_count()}"
        ),
        fsync=percentiles(fsync_ns),
        hot_path=percentiles(hot_ns),
        fsync_hist=histogram(fsync_ns),
        hot_path_hist=histogram(hot_ns),
        wall_s=time.perf_counter() - started,
    )
