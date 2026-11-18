from __future__ import annotations

import json
import sqlite3
from decimal import Decimal
from pathlib import Path

from tcore.application.coordinator import RuntimeStatus
from tcore.application.errors import ExchangeBanError, OrderRejectedError
from tcore.application.ports import OcoResult, OrderResult, OrderStatus
from tcore.domain import ids
from tcore.domain.model import PositionState
from tcore.domain.reconcile import ReconcileAction
from tests.application import chains
from tests.application.fakes import Env, cid, fill, make_env, oco_ids, persist_chain, run

SIG = "sig-1"
ENTRY = cid(SIG, ids.Leg.ENTRY)
OCO = oco_ids(SIG)


def oco_ok() -> OcoResult:
    return OcoResult(OCO.list_id, "777", "EXECUTING")


async def reconcile(env: Env) -> RuntimeStatus:
    return await env.reconciler().run()


def actions(env_rec) -> list[ReconcileAction]:
    return [d.action for _, d in env_rec.decisions]


async def last_audit(env: Env) -> tuple[str, int, str | None, dict]:
    src, passed, code, payload = (await env.audits())[-1]
    return src, passed, code, json.loads(payload)


def test_clean_start_runs(tmp_path: Path) -> None:
    async def body() -> None:
        env = await make_env(tmp_path)
        assert await reconcile(env) is RuntimeStatus.RUNNING
        src, passed, code, payload = await last_audit(env)
        assert (src, passed, code, payload["action"]) == ("RECONCILE", 1, None, "RUN")
        await env.repo.close()

    run(body())


def test_pending_buy_found_filled_loads_mytrades_and_protects(tmp_path: Path) -> None:
    async def body() -> None:
        env = await make_env(tmp_path)
        await persist_chain(env, chains.pending(SIG))
        env.exchange.query_script[ENTRY] = [
            OrderResult(ENTRY, None, OrderStatus.NOT_FOUND, Decimal(0)),
            OrderResult(ENTRY, None, OrderStatus.NOT_FOUND, Decimal(0)),
            OrderResult(ENTRY, "1001", OrderStatus.FILLED, Decimal("0.00166")),  # query by cid: no fills array
        ]
        env.exchange.fills_by_id["1001"] = (fill("0.00100", "60000"), fill("0.00066", "60000"))
        env.exchange.balances["BTC"] = Decimal("0.00166")
        env.exchange.script["place_protective_oco"] = [oco_ok()]
        rec = env.reconciler()
        assert await rec.run() is RuntimeStatus.RUNNING
        assert actions(rec) == [ReconcileAction.ADOPT_ENTRY_RESULT]
        assert env.clock.sleeps == [1000, 1000]
        assert env.exchange.args("get_order_fills") == [("BTCUSDT", "1001")]
        _, _, q, tp, sl, _ = env.exchange.args("place_protective_oco")[0]
        assert (q, tp, sl) == (Decimal("0.00166"), Decimal("61200.00"), Decimal("59400.00"))
        pos = await env.active()
        assert pos is not None and pos.state is PositionState.PROTECTED_SL_TP
        assert (await env.journal(pos))[ENTRY].status is OrderStatus.FILLED
        await env.repo.close()

    run(body())


def test_pending_buy_with_base_commission_dust(tmp_path: Path) -> None:
    async def body() -> None:
        env = await make_env(tmp_path)
        await persist_chain(env, chains.pending(SIG))
        env.exchange.orders[ENTRY] = OrderResult(ENTRY, "1001", OrderStatus.EXPIRED, Decimal("0.00009"))
        env.exchange.fills_by_id["1001"] = (fill("0.00009", commission="0.00001", asset="BTC"),)
        assert await reconcile(env) is RuntimeStatus.RUNNING
        assert await env.active() is None
        assert env.exchange.count("place_protective_oco") == 0
        await env.repo.close()

    run(body())


def test_pending_buy_not_found_three_times_abandons(tmp_path: Path) -> None:
    async def body() -> None:
        env = await make_env(tmp_path)
        pos = await persist_chain(env, chains.pending(SIG))
        rec = env.reconciler()
        assert await rec.run() is RuntimeStatus.RUNNING
        assert actions(rec) == [ReconcileAction.ABANDON_ENTRY]
        assert env.exchange.count("query_order") == 3 and env.clock.sleeps == [1000, 1000]
        assert (await env.repo.get_position(pos.position_id)).state is PositionState.ABANDONED
        assert (await env.journal(pos))[ENTRY].status is OrderStatus.NOT_FOUND
        await env.repo.close()

    run(body())


def test_pending_buy_still_open_halts(tmp_path: Path) -> None:
    async def body() -> None:
        env = await make_env(tmp_path)
        await persist_chain(env, chains.pending(SIG))
        env.exchange.orders[ENTRY] = OrderResult(ENTRY, "1001", OrderStatus.ACKED, Decimal(0))
        assert await reconcile(env) is RuntimeStatus.HALTED_NEEDS_RECONCILE
        assert env.coordinator.halt_reason == "ENTRY_UNRESOLVED"
        await env.repo.close()

    run(body())


def test_filled_without_oco_submits_protection(tmp_path: Path) -> None:
    async def body() -> None:
        env = await make_env(tmp_path)
        await persist_chain(env, chains.filled(SIG))
        env.exchange.fills_by_id["1001"] = (fill("0.01", "60000"),)
        env.exchange.balances["BTC"] = Decimal("0.01")
        env.exchange.script["place_protective_oco"] = [oco_ok()]
        rec = env.reconciler()
        assert await rec.run() is RuntimeStatus.RUNNING
        assert actions(rec) == [ReconcileAction.SUBMIT_PROTECTION]
        pos = await env.active()
        assert pos is not None and pos.state is PositionState.PROTECTED_SL_TP
        await env.repo.close()

    run(body())


def test_filled_oco_rejected_delegates_to_emergency(tmp_path: Path) -> None:
    async def body() -> None:
        env = await make_env(tmp_path)
        pos = await persist_chain(env, chains.filled(SIG))
        e0 = cid(SIG, ids.Leg.EMERGENCY, 0)
        env.exchange.fills_by_id["1001"] = (fill("0.01", "60000"),)
        env.exchange.balances["BTC"] = Decimal("0.01")
        env.exchange.script["place_protective_oco"] = [OrderRejectedError(-2010, "would trigger")]
        env.exchange.script["place_market_sell"] = [OrderResult(e0, "9000", OrderStatus.FILLED, Decimal("0.01"))]
        assert await reconcile(env) is RuntimeStatus.RUNNING
        assert (await env.repo.get_position(pos.position_id)).state is PositionState.CLOSED
        await env.repo.close()

    run(body())


def test_protecting_with_open_oco_is_acknowledged(tmp_path: Path) -> None:
    async def body() -> None:
        env = await make_env(tmp_path)
        pos = await persist_chain(env, chains.protecting(SIG))
        env.exchange.open_ids |= {OCO.take_profit_id, OCO.stop_loss_id}
        env.exchange.balances["BTC"] = Decimal("0.01")
        rec = env.reconciler()
        assert await rec.run() is RuntimeStatus.RUNNING
        assert actions(rec) == [ReconcileAction.ACK_PROTECTION]
        assert (await env.repo.get_position(pos.position_id)).state is PositionState.PROTECTED_SL_TP
        await env.repo.close()

    run(body())


def test_protecting_without_oco_resubmits_same_ids(tmp_path: Path) -> None:
    async def body() -> None:
        env = await make_env(tmp_path)
        await persist_chain(env, chains.protecting(SIG))
        env.exchange.balances["BTC"] = Decimal("0.01")
        env.exchange.script["place_protective_oco"] = [oco_ok()]
        assert await reconcile(env) is RuntimeStatus.RUNNING
        _, oco, _, tp, sl, sl_lim = env.exchange.args("place_protective_oco")[0]
        assert (oco, tp, sl, sl_lim) == (OCO, Decimal("61200.00"), Decimal("59400.00"), Decimal("59340.60"))
        await env.repo.close()

    run(body())


def test_protected_oco_open_runs(tmp_path: Path) -> None:
    async def body() -> None:
        env = await make_env(tmp_path)
        await persist_chain(env, chains.protected(SIG))
        env.exchange.open_ids |= {OCO.take_profit_id, OCO.stop_loss_id}
        env.exchange.balances["BTC"] = Decimal("0.01")
        assert await reconcile(env) is RuntimeStatus.RUNNING
        await env.repo.close()

    run(body())


def test_protected_oco_executed_while_down_marks_closed(tmp_path: Path) -> None:
    async def body() -> None:
        env = await make_env(tmp_path)
        pos = await persist_chain(env, chains.protected(SIG))
        assert await reconcile(env) is RuntimeStatus.RUNNING
        assert (await env.repo.get_position(pos.position_id)).state is PositionState.CLOSED
        await env.repo.close()

    run(body())


def test_protection_missing_halts(tmp_path: Path) -> None:
    async def body() -> None:
        env = await make_env(tmp_path)
        await persist_chain(env, chains.protected(SIG))
        env.exchange.balances["BTC"] = Decimal("0.01")
        assert await reconcile(env) is RuntimeStatus.HALTED_NEEDS_RECONCILE
        _, passed, code, _ = await last_audit(env)
        assert (passed, code) == (0, "PROTECTION_MISSING")
        assert "PROTECTION_MISSING" in env.alerts.codes()
        await env.repo.close()

    run(body())


def test_emergency_exit_resumed(tmp_path: Path) -> None:
    async def body() -> None:
        env = await make_env(tmp_path)
        pos = await persist_chain(env, chains.emergency(SIG))
        e0 = cid(SIG, ids.Leg.EMERGENCY, 0)
        env.exchange.balances["BTC"] = Decimal("0.01")
        env.exchange.script["place_market_sell"] = [OrderResult(e0, "9000", OrderStatus.FILLED, Decimal("0.01"))]
        rec = env.reconciler()
        assert await rec.run() is RuntimeStatus.RUNNING
        assert actions(rec) == [ReconcileAction.RESUME_EMERGENCY_EXIT]
        assert (await env.repo.get_position(pos.position_id)).state is PositionState.CLOSED
        await env.repo.close()

    run(body())


def test_orphan_order_halts(tmp_path: Path) -> None:
    async def body() -> None:
        env = await make_env(tmp_path)
        env.exchange.open_ids.add(cid("lost", ids.Leg.ENTRY))
        assert await reconcile(env) is RuntimeStatus.HALTED_NEEDS_RECONCILE
        assert env.coordinator.halt_reason == "ORPHAN_ORDER"
        assert (await last_audit(env))[2] == "ORPHAN_ORDER"
        await env.repo.close()

    run(body())


def test_foreign_open_order_is_ignored(tmp_path: Path) -> None:
    async def body() -> None:
        env = await make_env(tmp_path)
        env.exchange.open_ids.add("web_manual_123")
        assert await reconcile(env) is RuntimeStatus.RUNNING
        await env.repo.close()

    run(body())


def test_ghost_position_halts(tmp_path: Path) -> None:
    async def body() -> None:
        env = await make_env(tmp_path)
        env.exchange.balances["BTC"] = Decimal("0.01")
        assert await reconcile(env) is RuntimeStatus.HALTED_NEEDS_RECONCILE
        assert env.coordinator.halt_reason == "GHOST_POSITION"
        await env.repo.close()

    run(body())


def test_state_corruption_halts_and_audits(tmp_path: Path) -> None:
    async def body() -> None:
        env = await make_env(tmp_path)
        pos = await persist_chain(env, chains.protected(SIG))
        c = sqlite3.connect(env.db_path, isolation_level=None)
        c.execute("UPDATE positions_state SET net_qty = '1.0' WHERE position_id = ?", (pos.position_id,))
        c.close()
        assert await reconcile(env) is RuntimeStatus.HALTED_NEEDS_RECONCILE
        src, passed, code, _ = await last_audit(env)
        assert (src, passed, code) == ("RECONCILE", 0, "STATE_CORRUPTION")
        assert "STATE_CORRUPTION" in env.alerts.codes()
        assert env.exchange.calls == []  # no exchange action on corrupted state
        await env.repo.close()

    run(body())


def test_exchange_failure_during_reconcile_halts(tmp_path: Path) -> None:
    async def body() -> None:
        env = await make_env(tmp_path)
        env.exchange.script["get_open_order_ids"] = [ExchangeBanError("418")]
        assert await reconcile(env) is RuntimeStatus.HALTED_NEEDS_RECONCILE
        assert env.coordinator.halt_reason == "EXCHANGE_BAN"
        await env.repo.close()

    run(body())


def test_reconcile_runs_only_once(tmp_path: Path) -> None:
    async def body() -> None:
        env = await make_env(tmp_path)
        await reconcile(env)
        try:
            await reconcile(env)
        except RuntimeError:
            pass
        else:
            raise AssertionError("second reconcile must be refused")
        await env.repo.close()

    run(body())
