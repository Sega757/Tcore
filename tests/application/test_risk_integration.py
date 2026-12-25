"""Integration tests: risk gate on the live entry path, atomic settlement/release, rate budget.

These exercise the PRODUCTION wiring through make_env (real SQLite + real repo
transactions), complementing the unit tests of the gate and the ledger.
"""

import asyncio
from decimal import Decimal

import pytest

from tcore.application.ports import BookTick, EntrySignal, OrderResult, OrderStatus
from tcore.domain import ids
from tcore.domain.model import PositionState
from tests.application import chains
from tests.application.fakes import (
    ENTRY_PRICE,
    SYMBOL,
    cid,
    make_env,
    persist_chain,
    run,
)

SIG = "sig-risk"
QTY = Decimal("0.00166")


def test_entry_blocked_by_daily_loss_limit_and_audited(tmp_path) -> None:
    async def body() -> None:
        env = await make_env(tmp_path)
        await env.start_running()
        await env.ticks.on_tick(env.tick())  # a fresh tick must precede any entry
        # settle a maxed-out daily loss, then free exposure so ONLY the loss gate can fire
        ledger = _ledger_of(env)
        await ledger.reserve("seed", "USDT", Decimal("1"), env.clock.now_ms())
        await env.risk.settle("seed", Decimal("-100000"), env.clock.now_ms())
        env.exchange.script = {"place_entry_ioc": [_filled()]}
        assert await env.ticks.on_entry_signal(EntrySignal(SYMBOL, SIG)) is None
        audits = await env.audits()
        assert audits[-1][1] == 0 and audits[-1][2] == "DAILY_LOSS_LIMIT"
        assert await env.active() is None  # no position, no reservation leaked
        assert await ledger.open_reservation_ids("USDT") == ()
        await env.repo.close()

    run(body())


def test_entry_blocked_by_exposure_cap(tmp_path) -> None:
    async def body() -> None:
        env = await make_env(tmp_path)
        await env.start_running()
        await env.ticks.on_tick(env.tick())
        ledger = _ledger_of(env)
        # reserve the whole allowance under another position id
        await ledger.reserve("other", "USDT", Decimal("100000"), env.clock.now_ms())
        env.exchange.script = {"place_entry_ioc": [_filled()]}
        assert await env.ticks.on_entry_signal(EntrySignal(SYMBOL, SIG)) is None
        audits = await env.audits()
        assert audits[-1][2] == "ACCOUNT_EXPOSURE_LIMIT"
        await env.repo.close()

    run(body())


def test_happy_entry_reserves_atomically_and_close_settles_pnl(tmp_path) -> None:
    async def body() -> None:
        env = await make_env(tmp_path)
        await env.start_running()
        await env.ticks.on_tick(env.tick())
        env.exchange.script = {"place_entry_ioc": [_filled()], "place_protective_oco": [_oco_ok()]}
        pos = await env.ticks.on_entry_signal(EntrySignal(SYMBOL, SIG))
        assert pos is not None and pos.state is PositionState.PROTECTED_SL_TP
        ledger = _ledger_of(env)
        ids_open = await ledger.open_reservation_ids("USDT")
        assert ids_open == (pos.position_id,)
        # entry notional was reserved at the limit price
        snap = await env.risk.snapshot("USDT", env.clock.now_ms())
        assert snap.open_exposure_quote > 0
        assert snap.open_positions == 1

        # take-profit fills -> CLOSED + settlement in ONE transaction
        env.exchange.open_ids.clear()
        tp = OCO_TAKE_PROFIT(env)
        # 'tp-1' is the exchange id the fake registered OCO leg fills under (myTrades contract)
        env.exchange.orders[tp] = OrderResult(tp, "tp-1", OrderStatus.FILLED, pos.net_qty)
        closed = await env.ticks.sync_protected(SYMBOL)
        assert closed is not None and closed.state is PositionState.CLOSED
        snap = await env.risk.snapshot("USDT", env.clock.now_ms())
        assert snap.open_exposure_quote == 0 and snap.open_positions == 0
        assert not env.coordinator.is_halted
        await env.repo.close()

    run(body())


def test_abandoned_entry_releases_reservation_atomically(tmp_path) -> None:
    async def body() -> None:
        env = await make_env(tmp_path)
        await env.start_running()
        await env.ticks.on_tick(env.tick())
        from tcore.application.errors import OrderRejectedError

        env.exchange.script = {"place_entry_ioc": [OrderRejectedError(-2010, "insufficient balance")]}
        pos = await env.ticks.on_entry_signal(EntrySignal(SYMBOL, SIG))
        assert pos is not None and pos.state is PositionState.ABANDONED
        snap = await env.risk.snapshot("USDT", env.clock.now_ms())
        assert snap.open_exposure_quote == 0 and snap.open_positions == 0
        await env.repo.close()

    run(body())


def test_unpriced_third_asset_fee_halts_and_leaves_reservation_open(tmp_path) -> None:
    async def body() -> None:
        env = await make_env(tmp_path)
        pos = await persist_chain(env, chains.protected(SIG))
        # entry fills priced in BNB (third asset) without a quote valuation
        from tests.application.fakes import fill

        env.exchange.fills_by_id["1001"] = (fill(str(pos.net_qty), str(ENTRY_PRICE), Decimal("0.0001"), "BNB"),)
        # exit fills: the TP leg sold the whole net quantity (priced normally in USDT)
        env.exchange.fills_by_id["tp-1"] = (fill(str(pos.net_qty), "61200"),)
        env.exchange.open_ids.clear()
        tp = OCO_TAKE_PROFIT(env)
        env.exchange.orders[tp] = OrderResult(tp, "tp-1", OrderStatus.FILLED, pos.net_qty)
        closed = await env.ticks.sync_protected(SYMBOL)
        assert closed is not None and closed.state is PositionState.CLOSED
        assert env.coordinator.is_halted and env.coordinator.halt_reason == "RISK_SETTLEMENT_UNPRICED"
        ledger = _ledger_of(env)
        assert await ledger.open_reservation_ids("USDT") == (pos.position_id,)  # left for operator review
        await env.repo.close()

    run(body())


def test_coordinator_degrades_on_rate_budget(tmp_path) -> None:
    """TCORE-AUD-1.2: entries degrade BEFORE a 429 while the observed budget says so."""
    from tcore.infrastructure.rate_limit import RateLimitBudget

    async def body() -> None:
        env = await make_env(tmp_path)
        await env.start_running()
        await env.ticks.on_tick(env.tick())
        budget = RateLimitBudget(
            weight_limits={"1M": 6000},
            order_limits={"1M": 100},
            throttle_ratio=Decimal("0.8"),
        )
        budget.observe_headers({"X-MBX-USED-WEIGHT-1M": "5900"}, env.clock.monotonic_ms())
        env.coordinator._rate_budget = budget  # inject after make_env wiring
        await env.coordinator.refresh()
        assert "RATE_LIMIT" in env.coordinator.degrade_reasons
        allowed, reason = await env.coordinator.entries_allowed()
        assert not allowed and reason == "RATE_LIMIT"
        budget.observe_headers({"X-MBX-USED-WEIGHT-1M": "100"}, env.clock.monotonic_ms())
        await env.coordinator.refresh()
        assert "RATE_LIMIT" not in env.coordinator.degrade_reasons
        await env.repo.close()

    run(body())


def test_wall_clock_step_does_not_recover_stale_tick(tmp_path) -> None:
    """TCORE-AUD-1.12: freshness lives in the monotonic domain."""

    async def body() -> None:
        env = await make_env(tmp_path)
        await env.start_running()
        stale = BookTick(
            SYMBOL, 1, Decimal("59999.99"), Decimal("1"), Decimal("60000"), Decimal("1"), env.clock.monotonic_ms() - 5000
        )
        assert not await env.ticks.on_tick(stale)
        env.clock.advance_wall_only(3_600_000)  # wall jumps an hour: monotonic does not move
        assert await env.ticks.on_tick(env.tick())  # same monotonic instant is still fresh
        await env.repo.close()

    run(body())


def test_reservation_writeahead_survives_crash_before_send(tmp_path) -> None:
    """Intent + reservation commit BEFORE the exchange call; a crash after that leaves
    a recoverable PENDING_BUY with its OPEN reservation - never an unreserved live order."""

    async def body() -> None:
        env = await make_env(tmp_path)
        await env.start_running()
        await env.ticks.on_tick(env.tick())
        landed = asyncio.Event()

        async def crash_before_send(leg: str, c: str) -> None:
            if leg == "ENTRY":
                landed.set()
                raise KeyboardInterrupt  # simulated SIGINT right after the fsync

        env.exchange.on_place = crash_before_send
        env.exchange.script = {"place_entry_ioc": [_filled()]}
        with pytest.raises(KeyboardInterrupt):
            await env.ticks.on_entry_signal(EntrySignal(SYMBOL, SIG))
        active = await env.active()
        assert active is not None and active.state is PositionState.PENDING_BUY
        ledger = _ledger_of(env)
        assert await ledger.open_reservation_ids("USDT") == (active.position_id,)
        await env.repo.close()

    run(body())


def _ledger_of(env):
    return env.risk._ledger


def _filled() -> OrderResult:
    entry = cid(SIG, ids.Leg.ENTRY)
    return OrderResult(entry, "1001", OrderStatus.FILLED, QTY)


def _oco_ok():
    from tcore.application.ports import OcoResult
    from tests.application.fakes import oco_ids

    return OcoResult(oco_ids(SIG).list_id, "777", "EXECUTED")


def OCO_TAKE_PROFIT(env):
    from tests.application.fakes import oco_ids

    return oco_ids(SIG).take_profit_id
