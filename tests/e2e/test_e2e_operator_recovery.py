"""Crash & operator recovery: RECONCILE_MISMATCH blocks startup until an operator resolves it."""

from __future__ import annotations

import asyncio
import json
import sqlite3
from decimal import Decimal
from pathlib import Path

from tcore.application.ports import OrderIntent
from tcore.domain import fsm, ids
from tcore.domain.model import Position, PositionState, new_pending_position
from tcore.domain.quantize import Fill, SymbolFilters
from tcore.infrastructure.sqlite_repo import SqliteStateRepository
from tcore.presentation import cli
from tcore.presentation.operator import OperatorAction
from tcore.presentation.runner import ExitCode
from tcore.sim.exchange import serve
from tests.e2e.harness import SYM, make_runner, make_sim, read_all_positions, run, running, settings_for, stop

F = SymbolFilters(SYM, "BTC", "USDT", Decimal("0.00001"), Decimal("0.01"), Decimal("0.00001"), Decimal("5"))
T0 = 1_700_000_000_000


async def seed_mismatch(db: Path) -> Position:
    """A protected position whose OCO vanished without a fill: PROTECTION_MISSING -> RECONCILE_MISMATCH."""
    repo = SqliteStateRepository(db)
    await repo.initialize()
    try:
        p = new_pending_position("e2e", SYM, "crash-1", T0)
        cid = ids.client_order_id("e2e", SYM, "crash-1", ids.Leg.ENTRY, 0)
        await repo.insert_position_with_intent(p, OrderIntent(cid, p.position_id, ids.Leg.ENTRY, 0, "{}", T0))
        filled = fsm.transition(p, fsm.EntryResolved((Fill(Decimal("0.0005"), Decimal("60000"), Decimal(0), "USDT"),), F), T0 + 1)
        await repo.update_position(filled, p.version)
        protecting = fsm.transition(filled, fsm.ProtectionSubmitted(Decimal("59100.00"), Decimal("61800.00"), F), T0 + 2)
        oco = ids.oco_client_order_ids("e2e", SYM, "crash-1", 0)
        await repo.update_position_with_intent(
            protecting, filled.version, OrderIntent(oco.list_id, p.position_id, ids.Leg.PROTECT_OCO, 0, "{}", T0)
        )
        protected = fsm.transition(protecting, fsm.ProtectionAcked(), T0 + 3)
        await repo.update_position(protected, protecting.version)
        mismatch = fsm.transition(protected, fsm.ProtectionMissing(), T0 + 4)
        await repo.update_position(mismatch, protected.version)
        return mismatch
    finally:
        await repo.close()


def _operator_audit(db: Path) -> list[tuple[int, str | None, dict[str, object]]]:
    con = sqlite3.connect(db)
    rows = con.execute(
        "SELECT guardrails_passed, reject_code, payload_json FROM decision_audit_log WHERE source='OPERATOR'"
    ).fetchall()
    con.close()
    return [(r[0], r[1], json.loads(r[2])) for r in rows]


def test_mismatch_blocks_start_operator_close_then_runs(tmp_path: Path, capsys) -> None:
    db = tmp_path / "db.sqlite"

    async def body() -> None:
        stuck = await seed_mismatch(db)
        sim = make_sim()  # the position was sold by hand: exchange is flat
        async with serve(sim) as ep:
            settings = settings_for(ep, db)
            first = make_runner(settings)
            assert await first.run() is ExitCode.HALTED_AT_START
            assert sim.stream_count(SYM) == 0

            assert await cli.cmd_reconcile_show(settings, 10) == ExitCode.HALTED_AT_START
            shown = capsys.readouterr().out
            assert "RECONCILE_MISMATCH" in shown and stuck.position_id in shown and "VERDICT: HALT" in shown

            assert await cli.cmd_reconcile_resolve(settings, stuck.position_id, OperatorAction.CLOSE, False) == ExitCode.OK
            assert "-> CLOSED" in capsys.readouterr().out

            second = make_runner(settings)
            task = asyncio.create_task(second.run())
            await running(second, sim)
            assert await stop(second, task) is ExitCode.OK

        (p,) = await read_all_positions(db)
        assert p.state is PositionState.CLOSED
        (row,) = _operator_audit(db)
        assert row[0] == 1 and row[1] is None
        assert row[2]["action"] == "CLOSE" and row[2]["state_hash"] == stuck.state_hash

    run(body())


def test_operator_close_refused_while_exchange_holds_balance(tmp_path: Path, capsys) -> None:
    db = tmp_path / "db.sqlite"

    async def body() -> None:
        stuck = await seed_mismatch(db)
        sim = make_sim(balances={"USDT": Decimal("1000"), "BTC": Decimal("0.0005")})
        async with serve(sim) as ep:
            settings = settings_for(ep, db)
            assert await cli.cmd_reconcile_resolve(settings, stuck.position_id, OperatorAction.CLOSE, False) == ExitCode.USAGE
            assert "not dust" in capsys.readouterr().err
            assert _operator_audit(db) == []

    run(body())


def test_operator_reprotect_uses_fresh_oco_ids_and_runtime_accepts_it(tmp_path: Path, capsys) -> None:
    db = tmp_path / "db.sqlite"

    async def body() -> None:
        stuck = await seed_mismatch(db)
        sim = make_sim(balances={"USDT": Decimal("1000"), "BTC": Decimal("0.0005")})
        async with serve(sim) as ep:
            settings = settings_for(ep, db)
            assert await cli.cmd_reconcile_resolve(settings, stuck.position_id, OperatorAction.PROTECT, False) == ExitCode.OK
            assert "-> PROTECTED_SL_TP" in capsys.readouterr().out
            oco1 = ids.oco_client_order_ids("e2e", SYM, "crash-1", 1)
            assert sim.orders[oco1.take_profit_id].status == "NEW"  # attempt 1: the old list id is never reused
            assert ids.oco_client_order_ids("e2e", SYM, "crash-1", 0).take_profit_id not in sim.orders

            runner = make_runner(settings)
            task = asyncio.create_task(runner.run())
            await running(runner, sim)
            assert [d.action.value for _, d in runner.decisions] == ["RUN"]
            assert await stop(runner, task) is ExitCode.OK
        (row,) = _operator_audit(db)
        assert row[2]["action"] == "PROTECT" and row[2]["oco_attempt"] == 1

    run(body())


def test_operator_refuses_non_mismatch_and_unknown(tmp_path: Path, capsys) -> None:
    db = tmp_path / "db.sqlite"

    async def body() -> None:
        sim = make_sim()
        async with serve(sim) as ep:
            settings = settings_for(ep, db)
            assert await cli.cmd_reconcile_resolve(settings, "f" * 32, OperatorAction.CLOSE, False) == ExitCode.USAGE
            assert "not found" in capsys.readouterr().err

    run(body())


def test_operator_refuses_corrupted_state(tmp_path: Path, capsys) -> None:
    db = tmp_path / "db.sqlite"

    async def body() -> None:
        stuck = await seed_mismatch(db)
        con = sqlite3.connect(db, isolation_level=None)
        con.execute("UPDATE positions_state SET net_qty='9' WHERE position_id=?", (stuck.position_id,))
        con.close()
        sim = make_sim()
        async with serve(sim) as ep:
            settings = settings_for(ep, db)
            # even --force never resolves a position whose state_hash does not verify
            assert await cli.cmd_reconcile_resolve(settings, stuck.position_id, OperatorAction.CLOSE, True) == ExitCode.USAGE
            assert "state_hash mismatch" in capsys.readouterr().err
            assert _operator_audit(db) == []
            assert await cli.cmd_reconcile_show(settings, 5) == ExitCode.HALTED_AT_START
            assert "STATE_CORRUPTION" in capsys.readouterr().out

    run(body())
