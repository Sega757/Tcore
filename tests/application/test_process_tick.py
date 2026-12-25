from __future__ import annotations

import json
from decimal import Decimal
from pathlib import Path

import pytest

from tcore.application.coordinator import RuntimeStatus
from tcore.application.errors import (
    DuplicateOrderIntentError,
    ExchangeBanError,
    OrderOutcomeUnknownError,
    OrderRejectedError,
    RateLimitExceededError,
)
from tcore.application.ports import OcoResult, OrderIntent, OrderResult, OrderStatus, OrderStatusUpdate
from tcore.application.process_tick import EntrySignal
from tcore.domain import ids
from tcore.domain.model import PositionState, new_pending_position
from tests.application.fakes import (
    STRATEGY,
    T0,
    Env,
    Landed,
    cid,
    fill,
    make_env,
    not_found,
    oco_ids,
    run,
)

SIG = "sig-1"
ENTRY = cid(SIG, ids.Leg.ENTRY)
OCO = oco_ids(SIG)
QTY = Decimal("0.00166")


def entry_fill(qty: str = "0.00166", with_fills: bool = True, status: OrderStatus = OrderStatus.FILLED) -> OrderResult:
    fills = (fill(qty),) if with_fills and Decimal(qty) > 0 else ()
    return OrderResult(ENTRY, "1001", status, Decimal(qty), fills)


def oco_ok() -> OcoResult:
    return OcoResult(OCO.list_id, "777", "EXECUTING")


async def ready(tmp_path: Path) -> Env:
    env = await make_env(tmp_path)
    await env.start_running()
    assert await env.ticks.on_tick(env.tick())
    return env


def rejects(audits: list[tuple[str, int, str | None, str]]) -> list[str | None]:
    return [code for _, passed, code, _ in audits if not passed]


def test_happy_path_to_protected_then_closed(tmp_path: Path) -> None:
    async def body() -> None:
        env = await ready(tmp_path)
        seen: list[OrderStatus] = []

        async def hook(leg: str, c: str) -> None:
            pos = await env.active()
            seen.append((await env.journal(pos))[c].status)

        env.exchange.on_place = hook
        env.exchange.script = {"place_entry_ioc": [entry_fill()], "place_protective_oco": [oco_ok()]}
        pos = await env.ticks.on_entry_signal(EntrySignal("BTCUSDT", SIG))
        assert pos is not None and pos.state is PositionState.PROTECTED_SL_TP
        assert seen == [OrderStatus.INTENT]  # entry intent fsync'd before the send
        assert env.exchange.args("place_entry_ioc") == [("BTCUSDT", ENTRY, QTY, Decimal("60060.00"))]
        _, ids_, q, tp, sl, sl_lim = env.exchange.args("place_protective_oco")[0]
        assert (ids_, q, tp, sl, sl_lim) == (OCO, QTY, Decimal("61200.00"), Decimal("59400.00"), Decimal("59340.60"))
        j = await env.journal(pos)
        assert j[ENTRY].status is OrderStatus.FILLED and j[ENTRY].exchange_order_id == "1001"
        assert j[OCO.list_id].status is OrderStatus.ACKED and j[OCO.list_id].exchange_order_id == "777"
        audits = await env.audits()
        assert audits[-1][1] == 1 and json.loads(audits[-1][3])["quantity"] == "0.00166"

        # TP fills: OCO legs leave the book
        env.exchange.open_ids.clear()
        env.exchange.orders[OCO.take_profit_id] = OrderResult(OCO.take_profit_id, "tp-1", OrderStatus.FILLED, QTY)
        closed = await env.ticks.sync_protected("BTCUSDT")
        assert closed is not None and closed.state is PositionState.CLOSED
        assert (await env.journal(pos))[OCO.list_id].status is OrderStatus.FILLED
        assert await env.active() is None
        await env.repo.close()

    run(body())


def test_sync_protected_noop_while_oco_open(tmp_path: Path) -> None:
    async def body() -> None:
        env = await ready(tmp_path)
        env.exchange.script = {"place_entry_ioc": [entry_fill()], "place_protective_oco": [oco_ok()]}
        pos = await env.ticks.on_entry_signal(EntrySignal("BTCUSDT", SIG))
        same = await env.ticks.sync_protected("BTCUSDT")
        assert same == pos
        await env.repo.close()

    run(body())


def test_sync_protected_missing_protection_halts(tmp_path: Path) -> None:
    async def body() -> None:
        env = await ready(tmp_path)
        env.exchange.script = {"place_entry_ioc": [entry_fill()], "place_protective_oco": [oco_ok()]}
        await env.ticks.on_entry_signal(EntrySignal("BTCUSDT", SIG))
        env.exchange.open_ids.clear()
        for leg in (OCO.take_profit_id, OCO.stop_loss_id):
            env.exchange.orders[leg] = OrderResult(leg, "x", OrderStatus.CANCELED, Decimal(0))
        out = await env.ticks.sync_protected("BTCUSDT")
        assert out is not None and out.state is PositionState.RECONCILE_MISMATCH
        assert env.coordinator.status is RuntimeStatus.HALTED_NEEDS_RECONCILE
        await env.repo.close()

    run(body())


def test_dust_fill(tmp_path: Path) -> None:
    async def body() -> None:
        env = await ready(tmp_path)
        env.exchange.script = {"place_entry_ioc": [entry_fill("0.00008", status=OrderStatus.EXPIRED)]}
        pos = await env.ticks.on_entry_signal(EntrySignal("BTCUSDT", SIG))
        assert pos is not None and pos.state is PositionState.DUST
        assert "DUST_POSITION" in env.alerts.codes()
        assert env.exchange.count("place_protective_oco") == 0
        await env.repo.close()

    run(body())


def test_base_commission_pushes_fill_into_dust(tmp_path: Path) -> None:
    async def body() -> None:
        env = await ready(tmp_path)
        r = OrderResult(
            ENTRY, "1001", OrderStatus.EXPIRED, Decimal("0.00009"), (fill("0.00009", commission="0.00001", asset="BTC"),)
        )
        env.exchange.script = {"place_entry_ioc": [r]}
        pos = await env.ticks.on_entry_signal(EntrySignal("BTCUSDT", SIG))
        assert pos is not None and pos.state is PositionState.DUST
        await env.repo.close()

    run(body())


def test_entry_timeout_recovered_by_cid_and_mytrades(tmp_path: Path) -> None:
    async def body() -> None:
        env = await ready(tmp_path)
        env.exchange.script = {
            "place_entry_ioc": [Landed(entry_fill(), OrderOutcomeUnknownError("timeout"))],
            "place_protective_oco": [oco_ok()],
        }
        pos = await env.ticks.on_entry_signal(EntrySignal("BTCUSDT", SIG))
        assert pos is not None and pos.state is PositionState.PROTECTED_SL_TP
        assert env.exchange.args("get_order_fills") == [("BTCUSDT", "1001")]
        assert env.exchange.count("place_entry_ioc") == 1
        await env.repo.close()

    run(body())


def test_entry_timeout_not_found_abandons(tmp_path: Path) -> None:
    async def body() -> None:
        env = await ready(tmp_path)
        env.exchange.script = {"place_entry_ioc": [OrderOutcomeUnknownError("timeout")]}
        pos = await env.ticks.on_entry_signal(EntrySignal("BTCUSDT", SIG))
        assert pos is not None and pos.state is PositionState.ABANDONED
        assert env.clock.sleeps == [1000, 1000]
        assert (await env.journal(pos))[ENTRY].status is OrderStatus.NOT_FOUND
        assert env.coordinator.status is RuntimeStatus.RUNNING
        await env.repo.close()

    run(body())


def test_entry_rejected_abandons(tmp_path: Path) -> None:
    async def body() -> None:
        env = await ready(tmp_path)
        env.exchange.script = {"place_entry_ioc": [OrderRejectedError(-2010, "no balance")]}
        pos = await env.ticks.on_entry_signal(EntrySignal("BTCUSDT", SIG))
        assert pos is not None and pos.state is PositionState.ABANDONED
        assert (await env.journal(pos))[ENTRY].error_code == -2010
        await env.repo.close()

    run(body())


def test_ioc_expired_without_execution_abandons(tmp_path: Path) -> None:
    async def body() -> None:
        env = await ready(tmp_path)
        env.exchange.script = {"place_entry_ioc": [entry_fill("0", status=OrderStatus.EXPIRED)]}
        pos = await env.ticks.on_entry_signal(EntrySignal("BTCUSDT", SIG))
        assert pos is not None and pos.state is PositionState.ABANDONED
        await env.repo.close()

    run(body())


def test_oco_rejected_goes_to_emergency_close(tmp_path: Path) -> None:
    async def body() -> None:
        env = await ready(tmp_path)
        e0 = cid(SIG, ids.Leg.EMERGENCY, 0)
        env.exchange.script = {
            "place_entry_ioc": [entry_fill()],
            "place_protective_oco": [OrderRejectedError(-2010, "would trigger")],
            "place_market_sell": [OrderResult(e0, "9000", OrderStatus.FILLED, QTY)],
        }
        pos = await env.ticks.on_entry_signal(EntrySignal("BTCUSDT", SIG))
        assert pos is not None and pos.state is PositionState.CLOSED
        assert env.exchange.args("place_market_sell") == [("BTCUSDT", e0, QTY)]
        assert (await env.journal(pos))[OCO.list_id].status is OrderStatus.REJECTED
        await env.repo.close()

    run(body())


def test_oco_timeout_but_placed_is_acknowledged(tmp_path: Path) -> None:
    async def body() -> None:
        env = await ready(tmp_path)
        env.exchange.script = {"place_entry_ioc": [entry_fill()], "place_protective_oco": [OrderOutcomeUnknownError("t")]}
        env.exchange.orders[OCO.take_profit_id] = OrderResult(OCO.take_profit_id, "tp-1", OrderStatus.ACKED, Decimal(0))
        pos = await env.ticks.on_entry_signal(EntrySignal("BTCUSDT", SIG))
        assert pos is not None and pos.state is PositionState.PROTECTED_SL_TP
        assert env.exchange.count("place_protective_oco") == 1
        # the resting leg answers ACKED on the first direct probe: no resolve_order spin
        assert env.clock.sleeps == []
        await env.repo.close()

    run(body())


def test_oco_timeout_not_found_resubmits_once(tmp_path: Path) -> None:
    async def body() -> None:
        env = await ready(tmp_path)
        env.exchange.script = {
            "place_entry_ioc": [entry_fill()],
            "place_protective_oco": [OrderOutcomeUnknownError("t"), oco_ok()],
        }
        pos = await env.ticks.on_entry_signal(EntrySignal("BTCUSDT", SIG))
        assert pos is not None and pos.state is PositionState.PROTECTED_SL_TP
        calls = env.exchange.args("place_protective_oco")
        assert len(calls) == 2 and calls[0][1] == calls[1][1] == OCO
        await env.repo.close()

    run(body())


def test_oco_unknown_twice_halts(tmp_path: Path) -> None:
    async def body() -> None:
        env = await ready(tmp_path)
        env.exchange.script = {
            "place_entry_ioc": [entry_fill()],
            "place_protective_oco": [OrderOutcomeUnknownError("t"), OrderOutcomeUnknownError("t")],
        }
        pos = await env.ticks.on_entry_signal(EntrySignal("BTCUSDT", SIG))
        assert pos is not None and pos.state is PositionState.PROTECTING
        assert env.coordinator.halt_reason == "PROTECTION_UNRESOLVED"
        await env.repo.close()

    run(body())


def test_stale_tick_degrades_and_blocks_entry(tmp_path: Path) -> None:
    async def body() -> None:
        env = await make_env(tmp_path)
        await env.start_running()
        assert not await env.ticks.on_tick(env.tick(age_ms=1001))
        assert env.coordinator.status is RuntimeStatus.DEGRADED_NO_ENTRIES
        assert await env.ticks.on_entry_signal(EntrySignal("BTCUSDT", SIG)) is None
        assert env.exchange.calls == []
        assert rejects(await env.audits()) == ["STALE_TICK", "STALE_TICK"]
        # a cached tick that ages out is also rejected
        assert await env.ticks.on_tick(env.tick())
        assert env.coordinator.status is RuntimeStatus.RUNNING
        env.clock.advance(1500)
        assert await env.ticks.on_entry_signal(EntrySignal("BTCUSDT", SIG)) is None
        assert env.coordinator.status is RuntimeStatus.DEGRADED_NO_ENTRIES
        assert await env.ticks.on_tick(env.tick(update_id=2))
        assert env.coordinator.status is RuntimeStatus.RUNNING
        await env.repo.close()

    run(body())


def test_stale_audit_only_on_transition(tmp_path: Path) -> None:
    async def body() -> None:
        env = await make_env(tmp_path)
        await env.start_running()
        for _ in range(5):
            await env.ticks.on_tick(env.tick(age_ms=5000))
        assert rejects(await env.audits()) == ["STALE_TICK"]
        await env.repo.close()

    run(body())


def test_rate_limit_blocks_entries_until_retry_after(tmp_path: Path) -> None:
    async def body() -> None:
        env = await ready(tmp_path)
        env.exchange.script = {"place_entry_ioc": [RateLimitExceededError("429", 5000)]}
        pos = await env.ticks.on_entry_signal(EntrySignal("BTCUSDT", SIG))
        assert pos is not None and pos.state is PositionState.ABANDONED
        assert env.coordinator.status is RuntimeStatus.DEGRADED_NO_ENTRIES
        await env.ticks.on_tick(env.tick(update_id=2))
        assert await env.ticks.on_entry_signal(EntrySignal("BTCUSDT", "sig-2")) is None
        assert rejects(await env.audits())[-1] == "RATE_LIMIT"
        env.clock.advance(5001)
        await env.ticks.on_tick(env.tick(update_id=3))
        sig3 = cid("sig-3", ids.Leg.ENTRY)
        env.exchange.script["place_entry_ioc"] = [OrderResult(sig3, "1002", OrderStatus.EXPIRED, Decimal(0))]
        again = await env.ticks.on_entry_signal(EntrySignal("BTCUSDT", "sig-3"))
        assert again is not None and again.state is PositionState.ABANDONED
        assert env.exchange.count("place_entry_ioc") == 2
        await env.repo.close()

    run(body())


def test_unknown_order_anywhere_blocks_entries(tmp_path: Path) -> None:
    async def body() -> None:
        env = await ready(tmp_path)
        other = new_pending_position(STRATEGY, "ETHUSDT", "e-1", T0)
        c = ids.client_order_id(STRATEGY, "ETHUSDT", "e-1", ids.Leg.ENTRY, 0)
        await env.repo.insert_position_with_intent(other, OrderIntent(c, other.position_id, ids.Leg.ENTRY, 0, "{}", T0))
        await env.repo.update_order_status(OrderStatusUpdate(c, OrderStatus.UNKNOWN, None, Decimal(0), None, T0))
        assert await env.ticks.on_entry_signal(EntrySignal("BTCUSDT", SIG)) is None
        assert env.coordinator.status is RuntimeStatus.DEGRADED_NO_ENTRIES
        assert rejects(await env.audits()) == ["UNKNOWN_ORDERS"]
        assert env.exchange.count("place_entry_ioc") == 0
        await env.repo.close()

    run(body())


def test_param_proposal_rejected(tmp_path: Path) -> None:
    async def body() -> None:
        env = await ready(tmp_path)
        assert await env.ticks.on_entry_signal(EntrySignal("BTCUSDT", SIG, {"reject": True})) is None
        audits = await env.audits()
        assert rejects(audits) == ["HARDWARE_REJECT"]
        assert env.exchange.calls == []
        await env.repo.close()

    run(body())


def test_second_signal_on_active_symbol_rejected(tmp_path: Path) -> None:
    async def body() -> None:
        env = await ready(tmp_path)
        env.exchange.script = {"place_entry_ioc": [entry_fill()], "place_protective_oco": [oco_ok()]}
        await env.ticks.on_entry_signal(EntrySignal("BTCUSDT", SIG))
        assert await env.ticks.on_entry_signal(EntrySignal("BTCUSDT", "sig-2")) is None
        assert rejects(await env.audits())[-1] == "ACTIVE_POSITION_EXISTS"
        await env.repo.close()

    run(body())


def test_unknown_symbol_and_no_tick_rejected(tmp_path: Path) -> None:
    async def body() -> None:
        env = await make_env(tmp_path)
        await env.start_running()
        assert await env.ticks.on_entry_signal(EntrySignal("ETHUSDT", SIG)) is None
        assert await env.ticks.on_entry_signal(EntrySignal("BTCUSDT", SIG)) is None
        assert rejects(await env.audits()) == ["UNKNOWN_SYMBOL", "STALE_TICK"]
        await env.repo.close()

    run(body())


def test_ban_during_entry_halts_and_keeps_unknown(tmp_path: Path) -> None:
    async def body() -> None:
        env = await ready(tmp_path)
        env.exchange.script = {"place_entry_ioc": [ExchangeBanError("418")]}
        pos = await env.ticks.on_entry_signal(EntrySignal("BTCUSDT", SIG))
        assert pos is not None and pos.state is PositionState.PENDING_BUY
        assert env.coordinator.status is RuntimeStatus.HALTED_NEEDS_RECONCILE
        assert (await env.journal(pos))[ENTRY].status is OrderStatus.UNKNOWN
        assert await env.ticks.on_entry_signal(EntrySignal("BTCUSDT", "sig-2")) is None
        await env.repo.close()

    run(body())


def test_insert_position_with_intent_is_atomic(tmp_path: Path) -> None:
    async def body() -> None:
        env = await make_env(tmp_path)
        a = new_pending_position(STRATEGY, "BTCUSDT", "a", T0)
        b = new_pending_position(STRATEGY, "ETHUSDT", "b", T0)
        c = ids.client_order_id(STRATEGY, "BTCUSDT", "a", ids.Leg.ENTRY, 0)
        await env.repo.insert_position_with_intent(a, OrderIntent(c, a.position_id, ids.Leg.ENTRY, 0, "{}", T0))
        with pytest.raises(DuplicateOrderIntentError):
            await env.repo.insert_position_with_intent(b, OrderIntent(c, b.position_id, ids.Leg.ENTRY, 0, "{}", T0))
        assert [p.symbol for p in await env.repo.get_active_positions()] == ["BTCUSDT"]
        await env.repo.close()

    run(body())


# ---- degrade reasons must normalize into valid audit reject codes -------------------


def test_signal_during_feed_loss_rejects_with_valid_code(tmp_path: Path) -> None:
    async def body() -> None:
        env = await ready(tmp_path)
        env.coordinator.add_reason("FEED:BTCUSDT")  # runner.feed_reason: WS stream lost
        pos = await env.ticks.on_entry_signal(EntrySignal("BTCUSDT", SIG))
        assert pos is None
        assert await env.active() is None
        # DEGRADED_NO_ENTRIES, never InvariantViolationError -> UNEXPECTED_ERROR halt
        assert env.coordinator.status is RuntimeStatus.DEGRADED_NO_ENTRIES
        assert env.coordinator.halt_reason is None
        assert rejects(await env.audits()) == ["FEED_UNAVAILABLE"]
        await env.repo.close()

    run(body())


def test_signal_during_mixed_degrade_rejects_with_valid_code(tmp_path: Path) -> None:
    async def body() -> None:
        env = await ready(tmp_path)
        # sorted(self._reasons)[0] picks FEED:<SYM> over RATE_LIMIT and STALE:<SYM>
        env.coordinator.add_reason("FEED:BTCUSDT")
        env.coordinator.add_reason("STALE:BTCUSDT")
        env.coordinator.note_rate_limit(None)
        pos = await env.ticks.on_entry_signal(EntrySignal("BTCUSDT", SIG))
        assert pos is None
        assert env.coordinator.halt_reason is None
        assert rejects(await env.audits())[-1] == "FEED_UNAVAILABLE"
        await env.repo.close()

    run(body())


# ---- unknown OCO outcome: a terminal leg is never silently ACKed ---------------------


@pytest.mark.parametrize("leg_status", [OrderStatus.FILLED, OrderStatus.CANCELED, OrderStatus.EXPIRED, OrderStatus.REJECTED])
def test_oco_unknown_leg_terminal_never_acks(tmp_path: Path, leg_status: OrderStatus) -> None:
    async def body() -> None:
        env = await ready(tmp_path)
        env.exchange.script = {"place_entry_ioc": [entry_fill()], "place_protective_oco": [OrderOutcomeUnknownError("t")]}
        env.exchange.query_script[OCO.take_profit_id] = [OrderResult(OCO.take_profit_id, "tp-x", leg_status, Decimal(0))]
        pos = await env.ticks.on_entry_signal(EntrySignal("BTCUSDT", SIG))
        assert pos is not None and pos.state is PositionState.PROTECTING  # not PROTECTED_SL_TP
        assert env.coordinator.halt_reason == "PROTECTION_UNRESOLVED"
        await env.repo.close()

    run(body())


def test_oco_unknown_tp_not_found_sl_open_acks(tmp_path: Path) -> None:
    """TP leg unknown but the SL leg is resting: the OCO is alive -> PROTECTED_SL_TP."""

    async def body() -> None:
        env = await ready(tmp_path)
        env.exchange.script = {"place_entry_ioc": [entry_fill()], "place_protective_oco": [OrderOutcomeUnknownError("t")]}
        env.exchange.query_script[OCO.stop_loss_id] = [OrderResult(OCO.stop_loss_id, "sl-1", OrderStatus.ACKED, Decimal(0))]
        pos = await env.ticks.on_entry_signal(EntrySignal("BTCUSDT", SIG))
        assert pos is not None and pos.state is PositionState.PROTECTED_SL_TP
        assert env.coordinator.halt_reason is None
        assert env.clock.sleeps == []  # the SL leg answers on the first probe round
        await env.repo.close()

    run(body())


# ---- fail-open hole closed: an unusable leg answer is never a silent ACK --------------


def test_oco_unknown_leg_unknown_status_fails_closed(tmp_path: Path) -> None:
    """OrderStatus.UNKNOWN is a valid OrderResult but is not an alive leg: never a silent ACK."""

    async def body() -> None:
        env = await ready(tmp_path)
        env.exchange.script = {"place_entry_ioc": [entry_fill()], "place_protective_oco": [OrderOutcomeUnknownError("t")]}
        env.exchange.query_script[OCO.take_profit_id] = [OrderResult(OCO.take_profit_id, "tp-x", OrderStatus.UNKNOWN, Decimal(0))]
        pos = await env.ticks.on_entry_signal(EntrySignal("BTCUSDT", SIG))
        assert pos is not None and pos.state is PositionState.PROTECTING  # not PROTECTED_SL_TP
        assert env.coordinator.halt_reason == "PROTECTION_UNRESOLVED"
        await env.repo.close()

    run(body())


@pytest.mark.parametrize("sl_status", [OrderStatus.FILLED, OrderStatus.CANCELED, OrderStatus.EXPIRED, OrderStatus.REJECTED])
def test_oco_tp_not_found_sl_terminal_fails_closed(tmp_path: Path, sl_status: OrderStatus) -> None:
    async def body() -> None:
        env = await ready(tmp_path)
        env.exchange.script = {"place_entry_ioc": [entry_fill()], "place_protective_oco": [OrderOutcomeUnknownError("t")]}
        env.exchange.query_script[OCO.take_profit_id] = [not_found(OCO.take_profit_id)]
        env.exchange.query_script[OCO.stop_loss_id] = [OrderResult(OCO.stop_loss_id, "sl-x", sl_status, Decimal(0))]
        pos = await env.ticks.on_entry_signal(EntrySignal("BTCUSDT", SIG))
        assert pos is not None and pos.state is PositionState.PROTECTING  # not PROTECTED_SL_TP
        assert env.coordinator.halt_reason == "PROTECTION_UNRESOLVED"
        # a decisive SL answer ends probing on the first round, without extra sleeps
        assert env.clock.sleeps == []
        await env.repo.close()

    run(body())
