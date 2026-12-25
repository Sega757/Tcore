from __future__ import annotations

import asyncio
from decimal import Decimal
from pathlib import Path

import pytest

from tcore.application.coordinator import RuntimeStatus
from tcore.application.errors import ExchangeBanError, OrderOutcomeUnknownError, OrderRejectedError
from tcore.application.ports import OrderResult, OrderStatus
from tcore.domain import ids
from tcore.domain.errors import InvariantViolationError
from tcore.domain.model import PositionState
from tests.application import chains
from tests.application.fakes import FILTERS, Env, Landed, cid, fill, make_env, persist_chain, record, run

SIG = "sig-1"
E0, E1, E2 = (cid(SIG, ids.Leg.EMERGENCY, a) for a in range(3))


def sold(c: str, qty: str = "0.01", status: OrderStatus = OrderStatus.FILLED, eid: str = "9000") -> OrderResult:
    return OrderResult(c, eid, status, Decimal(qty))


async def _setup(tmp_path: Path) -> tuple[Env, object]:
    env = await make_env(tmp_path)
    await env.start_running()
    pos = await persist_chain(env, chains.emergency(SIG))
    return env, pos


def test_success_on_first_attempt(tmp_path: Path) -> None:
    async def body() -> None:
        env, pos = await _setup(tmp_path)
        env.exchange.script["place_market_sell"] = [sold(E0)]
        out = await env.emergency.run(pos, FILTERS)
        assert out.state is PositionState.CLOSED
        assert env.exchange.args("place_market_sell") == [("BTCUSDT", E0, Decimal("0.01"))]
        j = await env.journal(pos)
        assert j[E0].status is OrderStatus.FILLED and j[E0].executed_qty == Decimal("0.01")
        assert env.coordinator.status is RuntimeStatus.RUNNING
        await env.repo.close()

    run(body())


def test_intent_committed_before_send(tmp_path: Path) -> None:
    async def body() -> None:
        env, pos = await _setup(tmp_path)
        seen: list[OrderStatus] = []

        async def hook(leg: str, c: str) -> None:
            seen.append((await env.journal(pos))[c].status)

        env.exchange.on_place = hook
        env.exchange.script["place_market_sell"] = [sold(E0)]
        await env.emergency.run(pos, FILTERS)
        assert seen == [OrderStatus.INTENT]
        await env.repo.close()

    run(body())


def test_reject_then_success_uses_next_cid(tmp_path: Path) -> None:
    async def body() -> None:
        env, pos = await _setup(tmp_path)
        env.exchange.script["place_market_sell"] = [OrderRejectedError(-2010, "insufficient"), sold(E1)]
        out = await env.emergency.run(pos, FILTERS)
        assert out.state is PositionState.CLOSED
        assert [a[1] for a in env.exchange.args("place_market_sell")] == [E0, E1]
        j = await env.journal(pos)
        assert j[E0].status is OrderStatus.REJECTED and j[E0].error_code == -2010
        assert j[E1].status is OrderStatus.FILLED
        await env.repo.close()

    run(body())


def test_timeout_but_filled_never_sells_twice(tmp_path: Path) -> None:
    async def body() -> None:
        env, pos = await _setup(tmp_path)
        env.exchange.script["place_market_sell"] = [Landed(sold(E0), OrderOutcomeUnknownError("timeout"))]
        out = await env.emergency.run(pos, FILTERS)
        assert out.state is PositionState.CLOSED
        assert env.exchange.count("place_market_sell") == 1
        assert ("query_order", ("BTCUSDT", E0)) in env.exchange.calls
        assert E1 not in (await env.journal(pos))
        await env.repo.close()

    run(body())


def test_timeout_and_not_found_halts_without_second_sale(tmp_path: Path) -> None:
    async def body() -> None:
        env, pos = await _setup(tmp_path)
        env.exchange.script["place_market_sell"] = [OrderOutcomeUnknownError("timeout")]
        out = await env.emergency.run(pos, FILTERS)
        assert out.state is PositionState.RECONCILE_MISMATCH
        assert env.exchange.count("place_market_sell") == 1
        assert env.exchange.count("query_order") == 3
        assert env.clock.sleeps == [1000, 1000]
        assert env.coordinator.status is RuntimeStatus.HALTED_NEEDS_RECONCILE
        assert (await env.journal(pos))[E0].status is OrderStatus.UNKNOWN
        await env.repo.close()

    run(body())


def test_three_rejects_reconcile_mismatch_and_halt(tmp_path: Path) -> None:
    async def body() -> None:
        env, pos = await _setup(tmp_path)
        env.exchange.script["place_market_sell"] = [OrderRejectedError(-2010, "x") for _ in range(3)]
        out = await env.emergency.run(pos, FILTERS)
        assert out.state is PositionState.RECONCILE_MISMATCH
        assert [a[1] for a in env.exchange.args("place_market_sell")] == [E0, E1, E2]
        assert env.coordinator.status is RuntimeStatus.HALTED_NEEDS_RECONCILE
        assert "EMERGENCY_EXIT_FAILED" in env.alerts.codes()
        assert (await env.repo.get_position(pos.position_id)).state is PositionState.RECONCILE_MISMATCH
        await env.repo.close()

    run(body())


def test_partial_expired_then_remainder(tmp_path: Path) -> None:
    async def body() -> None:
        env, pos = await _setup(tmp_path)
        env.exchange.script["place_market_sell"] = [
            sold(E0, "0.004", OrderStatus.EXPIRED),
            sold(E1, "0.006", eid="9001"),
        ]
        out = await env.emergency.run(pos, FILTERS)
        assert out.state is PositionState.CLOSED
        assert [a[2] for a in env.exchange.args("place_market_sell")] == [Decimal("0.01"), Decimal("0.006")]
        await env.repo.close()

    run(body())


def test_resume_after_restart_queries_pending_attempt(tmp_path: Path) -> None:
    async def body() -> None:
        env, pos = await _setup(tmp_path)
        await record(env, pos, E0, ids.Leg.EMERGENCY, 0, OrderStatus.UNKNOWN)
        env.exchange.orders[E0] = sold(E0)
        out = await env.emergency.run(pos, FILTERS)
        assert out.state is PositionState.CLOSED
        assert env.exchange.count("place_market_sell") == 0
        await env.repo.close()

    run(body())


def test_resume_skips_rejected_attempts(tmp_path: Path) -> None:
    async def body() -> None:
        env, pos = await _setup(tmp_path)
        await record(env, pos, E0, ids.Leg.EMERGENCY, 0, OrderStatus.REJECTED)
        env.exchange.script["place_market_sell"] = [sold(E1)]
        out = await env.emergency.run(pos, FILTERS)
        assert out.state is PositionState.CLOSED
        assert [a[1] for a in env.exchange.args("place_market_sell")] == [E1]
        await env.repo.close()

    run(body())


def test_other_exchange_error_halts(tmp_path: Path) -> None:
    async def body() -> None:
        env, pos = await _setup(tmp_path)
        env.exchange.script["place_market_sell"] = [ExchangeBanError("418")]
        out = await env.emergency.run(pos, FILTERS)
        assert out.state is PositionState.RECONCILE_MISMATCH
        assert env.coordinator.is_halted
        await env.repo.close()

    run(body())


def test_requires_emergency_state(tmp_path: Path) -> None:
    async def body() -> None:
        env = await make_env(tmp_path)
        pos = await persist_chain(env, chains.protected(SIG))
        with pytest.raises(InvariantViolationError):
            await env.emergency.run(pos, FILTERS)
        await env.repo.close()

    run(body())


# ---- settlement must use only really executed attempts ------------------------------


async def ledger_status(env: Env, position_id: str) -> str:
    def read() -> str:
        import sqlite3

        c = sqlite3.connect(env.db_path)
        try:
            return str(
                c.execute("SELECT status FROM account_risk_reservation WHERE position_id = ?", (position_id,)).fetchone()[0]
            )
        finally:
            c.close()

    return await asyncio.to_thread(read)


def test_canceled_first_attempt_does_not_break_settlement(tmp_path: Path) -> None:
    """A canceled/expired attempt (exchange id, executed 0) must not cause a false
    RISK_SETTLEMENT_UNAVAILABLE: only really executed orders enter the settlement."""

    async def body() -> None:
        env, pos = await _setup(tmp_path)
        await record(env, pos, E0, ids.Leg.EMERGENCY, 0, OrderStatus.CANCELED, "0", "9000")
        env.exchange.script["place_market_sell"] = [sold(E1, "0.01", OrderStatus.FILLED, "9001")]
        out = await env.emergency.run(pos, FILTERS)
        assert out.state is PositionState.CLOSED
        assert env.coordinator.halt_reason is None
        assert env.coordinator.status is RuntimeStatus.RUNNING
        assert env.exchange.args("place_market_sell") == [("BTCUSDT", E1, Decimal("0.01"))]
        j = await env.journal(pos)
        assert j[E1].status is OrderStatus.FILLED and j[E1].executed_qty == Decimal("0.01")
        assert await ledger_status(env, pos.position_id) == "SETTLED"
        await env.repo.close()

    run(body())


def test_stuck_unknown_row_does_not_double_count(tmp_path: Path) -> None:
    """A stuck UNKNOWN row with a stale journaled executed_qty is resolved with the
    exchange's CUMULATIVE value, which REPLACES the dict entry: sold never doubles."""

    async def body() -> None:
        env, pos = await _setup(tmp_path)
        await record(env, pos, E0, ids.Leg.EMERGENCY, 0, OrderStatus.UNKNOWN, "0.004", "9000")
        env.exchange.orders[E0] = sold(E0, "0.004", OrderStatus.FILLED, "9000")  # cumulative from exchange
        env.exchange.fills_by_id["9000"] = (fill("0.004", "59000"),)
        env.exchange.script["place_market_sell"] = [sold(E1, "0.006", OrderStatus.FILLED, "9001")]
        env.exchange.fills_by_id["9001"] = (fill("0.006", "59000"),)
        out = await env.emergency.run(pos, FILTERS)
        assert out.state is PositionState.CLOSED
        assert env.coordinator.halt_reason is None
        # the market sell covered only the remainder 0.01 - 0.004 (no double count of 0.004)
        assert env.exchange.args("place_market_sell") == [("BTCUSDT", E1, Decimal("0.006"))]
        j = await env.journal(pos)
        assert j[E0].executed_qty == Decimal("0.004") and j[E1].executed_qty == Decimal("0.006")
        assert await ledger_status(env, pos.position_id) == "SETTLED"
        await env.repo.close()

    run(body())
