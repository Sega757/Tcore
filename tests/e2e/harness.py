"""End-to-end harness: SimExchange over real localhost HTTP/WS + real SQLite + the real Runner."""

from __future__ import annotations

import asyncio
import random
from collections.abc import Awaitable, Callable
from dataclasses import replace
from decimal import Decimal
from pathlib import Path
from typing import Any, TypeVar

from tcore.application.account_risk import RiskLimits
from tcore.application.coordinator import RuntimeStatus
from tcore.domain.model import Position
from tcore.infrastructure.alerts import LoggingAlertSink
from tcore.infrastructure.bounds import parse_param_bounds, parse_param_proposal
from tcore.infrastructure.sqlite_repo import SqliteStateRepository
from tcore.presentation.runner import ExitCode, Runner
from tcore.presentation.settings import RuntimeSettings
from tcore.sim.exchange import SimEndpoints, SimExchange

T = TypeVar("T")
SYM = "BTCUSDT"
KEY = "e2ekey" + "K" * 30
SECRET = "e2esecret" + "S" * 30
BOUNDS = {
    "max_order_notional": ["10", "50"],
    "stop_loss_pct": ["0.5", "3"],
    "take_profit_pct": ["0.5", "6"],
    "max_slippage_bps": ["5", "30"],
    "max_tick_age_ms": ["500", "1500"],
}
PARAMS = {
    "max_order_notional": "20",
    "stop_loss_pct": "1.5",
    "take_profit_pct": "3",
    "max_slippage_bps": "10",
    "max_tick_age_ms": "1000",
}


def run(coro: Awaitable[T]) -> T:
    return asyncio.run(coro)  # type: ignore[arg-type]


def make_sim(**kw: Any) -> SimExchange:
    return SimExchange(KEY, SECRET, **kw)


def settings_for(ep: SimEndpoints, db: Path, **overrides: Any) -> RuntimeSettings:
    bounds = parse_param_bounds(BOUNDS)
    base = RuntimeSettings(
        rest_url=ep.rest_url,
        ws_url=ep.ws_url,
        api_key=KEY,
        api_secret=SECRET,
        db_path=db,
        strategy_id="e2e",
        symbols=(SYM,),
        bounds=bounds,
        params=parse_param_proposal(PARAMS, bounds),
        sync_interval_ms=100,
        ws_read_timeout_s=2.0,
        http_timeout_s=2.0,
        reconnect_base_ms=20,
        reconnect_max_ms=200,
        shutdown_grace_s=10.0,
        breakout_window=5,
        breakout_bps=Decimal("5"),
        account_risk=RiskLimits(Decimal("100000"), Decimal("100000"), 50),
    )
    return replace(base, **overrides) if overrides else base


def make_runner(settings: RuntimeSettings) -> Runner:
    return Runner(settings, alerts=LoggingAlertSink(), rng=random.Random(7))


async def until(pred: Callable[[], Awaitable[bool]], timeout_s: float = 8.0, what: str = "condition") -> None:
    deadline = asyncio.get_running_loop().time() + timeout_s
    while True:
        if await pred():
            return
        if asyncio.get_running_loop().time() > deadline:
            raise AssertionError(f"timeout waiting for {what}")
        await asyncio.sleep(0.02)


async def running(runner: Runner, sim: SimExchange) -> None:
    async def ready() -> bool:
        c = runner.coordinator
        return c is not None and c.status is RuntimeStatus.RUNNING and sim.stream_count(SYM) >= 1

    await until(ready, what="runtime RUNNING with a WS connection")


async def push(sim: SimExchange, bid: str, ask: str, times: int = 1, gap_s: float = 0.01) -> None:
    for _ in range(times):
        await sim.set_book(SYM, Decimal(bid), Decimal(ask))
        await asyncio.sleep(gap_s)


async def breakout(sim: SimExchange, level: Decimal) -> None:
    """Fill the 5-mid window flat at `level`, then break out by ~8 bps."""
    tick = Decimal("0.01")
    await push(sim, str(level - tick), str(level), times=5)
    hi = (level * Decimal("1.0008")).quantize(tick)
    await push(sim, str(hi - tick), str(hi))


async def active(runner: Runner) -> list[Position]:
    assert runner.repo is not None
    return list(await runner.repo.get_active_positions())


async def stop(runner: Runner, task: asyncio.Task[ExitCode]) -> ExitCode:
    runner.request_stop()
    return await asyncio.wait_for(task, timeout=15)


async def read_all_positions(db: Path) -> list[Position]:
    repo = SqliteStateRepository(db)
    await repo.initialize()
    try:
        import sqlite3

        con = sqlite3.connect(db)
        ids_ = [r[0] for r in con.execute("SELECT position_id FROM positions_state ORDER BY created_at_ms, position_id")]
        con.close()
        out = []
        for pid in ids_:
            p = await repo.get_position(pid)
            assert p is not None
            out.append(p)
        return out
    finally:
        await repo.close()
