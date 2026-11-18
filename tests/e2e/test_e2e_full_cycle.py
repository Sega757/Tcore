"""Full lifecycle over real HTTP/WS + real SQLite: two complete trades, then graceful shutdown."""

from __future__ import annotations

import asyncio
import json
import sqlite3
from decimal import Decimal
from pathlib import Path

from tcore.application.coordinator import RuntimeStatus
from tcore.application.ports import OrderStatus
from tcore.domain import ids
from tcore.domain.model import PositionState
from tcore.presentation.runner import ExitCode
from tcore.sim.exchange import Injection, serve
from tests.e2e.harness import (
    SYM,
    active,
    breakout,
    make_runner,
    make_sim,
    push,
    read_all_positions,
    run,
    running,
    settings_for,
    stop,
    until,
)


def test_two_full_trades_then_graceful_shutdown(tmp_path: Path) -> None:
    db = tmp_path / "e2e.sqlite"

    async def body() -> None:
        sim = make_sim()
        async with serve(sim) as ep:
            runner = make_runner(settings_for(ep, db))
            task = asyncio.create_task(runner.run())
            await running(runner, sim)
            assert [d.action.value for _, d in runner.decisions] == ["RUN"]

            # trade 1: breakout -> IOC fill with base commission -> OCO -> PROTECTED
            await breakout(sim, Decimal("60000.00"))

            async def protected() -> bool:
                ps = await active(runner)
                return len(ps) == 1 and ps[0].state is PositionState.PROTECTED_SL_TP

            await until(protected, what="first position PROTECTED_SL_TP")
            (p1,) = await active(runner)
            assert p1.net_qty == Decimal("0.00032")  # 0.00033 - 0.00000033 BTC fee, floored to step
            assert (p1.stop_price, p1.take_price) == (Decimal("59147.28"), Decimal("61849.44"))
            oco = ids.oco_client_order_ids("e2e", SYM, p1.signal_id, 0)
            assert sim.orders[oco.take_profit_id].status == "NEW" and sim.orders[oco.stop_loss_id].status == "NEW"

            # TP executes on the exchange; the background sync closes the position
            await push(sim, "61900.00", "61900.01")
            assert sim.orders[oco.take_profit_id].status == "FILLED"
            assert sim.orders[oco.stop_loss_id].status == "EXPIRED"

            async def flat() -> bool:
                return not await active(runner)

            await until(flat, what="first position CLOSED by sync loop")

            # trade 2 on the same symbol: the slot was released
            await breakout(sim, Decimal("61900.00"))
            await until(protected, what="second position PROTECTED_SL_TP")
            assert runner.coordinator is not None and runner.coordinator.status is RuntimeStatus.RUNNING
            code = await stop(runner, task)
            assert code is ExitCode.OK
            assert runner.repo is None and runner.rest is None  # resources closed

        positions = await read_all_positions(db)
        assert [p.state for p in positions] == [PositionState.CLOSED, PositionState.PROTECTED_SL_TP]
        con = sqlite3.connect(db)
        journal = {r[0]: r[1:] for r in con.execute("SELECT client_order_id, leg, status, executed_qty FROM order_journal")}
        audits = con.execute("SELECT source, guardrails_passed, reject_code, payload_json FROM decision_audit_log").fetchall()
        con.close()
        e1 = ids.client_order_id("e2e", SYM, positions[0].signal_id, ids.Leg.ENTRY, 0)
        assert journal[e1] == ("ENTRY", OrderStatus.FILLED.value, "0.00033")
        assert journal[oco.list_id][1] == OrderStatus.FILLED.value
        passed_entries = [json.loads(a[3]) for a in audits if a[0] == "STRATEGY" and a[1] == 1]
        assert len(passed_entries) == 2
        assert audits[0][0] == "RECONCILE" and json.loads(audits[0][3])["action"] == "RUN"

    run(body())


def test_shutdown_waits_for_in_flight_entry(tmp_path: Path) -> None:
    async def body() -> None:
        sim = make_sim()
        async with serve(sim) as ep:
            runner = make_runner(settings_for(ep, tmp_path / "db.sqlite"))
            task = asyncio.create_task(runner.run())
            await running(runner, sim)
            # the entry reaches the matching engine, the response is held for 0.6 s
            sim.inject["POST /api/v3/order"] = [Injection(apply_first_hang_s=0.6)]
            await breakout(sim, Decimal("60000.00"))
            await until(lambda: _entry_seen(sim), what="entry request in flight")
            runner.request_stop()  # SIGTERM during the in-flight POST
            code = await asyncio.wait_for(task, timeout=15)
            assert code is ExitCode.OK
        (p,) = [p for p in await read_all_positions(tmp_path / "db.sqlite")]
        assert p.state is PositionState.PROTECTED_SL_TP  # the step completed, nothing left half-done

    run(body())


async def _entry_seen(sim: object) -> bool:
    log = sim.request_log
    return ("POST", "/api/v3/order") in log


def test_ws_disconnect_degrades_reconnects_resyncs_and_recovers(tmp_path: Path) -> None:
    async def body() -> None:
        sim = make_sim()
        async with serve(sim) as ep:
            runner = make_runner(settings_for(ep, tmp_path / "db.sqlite"))
            task = asyncio.create_task(runner.run())
            await running(runner, sim)
            await push(sim, "59999.99", "60000.00")
            time_calls = sim.request_log.count(("GET", "/api/v3/time"))
            await sim.drop_streams()

            async def degraded() -> bool:
                c = runner.coordinator
                return c is not None and f"FEED:{SYM}" in c.degrade_reasons

            await until(degraded, what="DEGRADED_NO_ENTRIES after disconnect")
            assert runner.coordinator is not None
            assert runner.coordinator.status is RuntimeStatus.DEGRADED_NO_ENTRIES
            await until(lambda: _connected(sim), what="reconnect")
            assert runner.coordinator.status is RuntimeStatus.DEGRADED_NO_ENTRIES  # no fresh tick yet
            await push(sim, "59999.99", "60000.00")

            async def recovered() -> bool:
                c = runner.coordinator
                return c is not None and c.status is RuntimeStatus.RUNNING

            await until(recovered, what="RUNNING after a fresh tick")
            assert sim.request_log.count(("GET", "/api/v3/time")) > time_calls  # TimeSync resynced
            assert runner.reconnects[SYM] >= 1
            assert await stop(runner, task) is ExitCode.OK

    run(body())


async def _connected(sim: object) -> bool:
    return bool(sim.stream_count(SYM))


def test_ws_stall_triggers_reconnect(tmp_path: Path) -> None:
    async def body() -> None:
        sim = make_sim()
        async with serve(sim) as ep:
            runner = make_runner(settings_for(ep, tmp_path / "db.sqlite", ws_read_timeout_s=0.3))
            task = asyncio.create_task(runner.run())
            await running(runner, sim)

            async def reconnected() -> bool:
                return runner.reconnects.get(SYM, 0) >= 1

            await until(reconnected, what="stall -> reconnect")
            assert await stop(runner, task) is ExitCode.OK

    run(body())


def test_runtime_halt_on_ban_exits_4(tmp_path: Path) -> None:
    async def body() -> None:
        sim = make_sim()
        async with serve(sim) as ep:
            runner = make_runner(settings_for(ep, tmp_path / "db.sqlite"))
            task = asyncio.create_task(runner.run())
            await running(runner, sim)
            sim.inject["POST /api/v3/orderList/oco"] = [Injection(418, -1003, "IP banned", {"Retry-After": "120"})]
            await breakout(sim, Decimal("60000.00"))
            code = await asyncio.wait_for(task, timeout=15)
            assert code is ExitCode.HALTED_AT_RUNTIME
            assert runner.coordinator is not None and runner.coordinator.halt_reason == "EXCHANGE_BAN"

    run(body())


def test_startup_ghost_balance_refuses_to_trade(tmp_path: Path) -> None:
    async def body() -> None:
        sim = make_sim(balances={"USDT": Decimal("1000"), "BTC": Decimal("0.5")})
        async with serve(sim) as ep:
            runner = make_runner(settings_for(ep, tmp_path / "db.sqlite"))
            code = await runner.run()
            assert code is ExitCode.HALTED_AT_START
            assert sim.stream_count(SYM) == 0  # market data never opened
            assert "GHOST_POSITION" in runner.alerts.codes()  # type: ignore[attr-defined]

    run(body())


def test_reserved_balance_is_not_a_ghost(tmp_path: Path) -> None:
    async def body() -> None:
        sim = make_sim(balances={"USDT": Decimal("1000"), "BTC": Decimal("0.5")})
        async with serve(sim) as ep:
            runner = make_runner(settings_for(ep, tmp_path / "db.sqlite", reserved_balances={"BTC": Decimal("0.5")}))
            task = asyncio.create_task(runner.run())
            await running(runner, sim)
            assert await stop(runner, task) is ExitCode.OK

    run(body())


def test_unreachable_exchange_is_startup_failure(tmp_path: Path) -> None:
    async def body() -> None:
        sim = make_sim()
        async with serve(sim) as ep:
            dead = ep.rest_url.rsplit(":", 1)[0] + ":1"
            runner = make_runner(settings_for(ep, tmp_path / "db.sqlite", rest_url=dead))
            assert await runner.run() is ExitCode.STARTUP_FAILED

    run(body())
