"""Integration tests on a real on-disk SQLite file (tmp_path, never :memory:).

Risks covered: lost writes (WAL/FULL not actually on), two active positions per
symbol, lost update under concurrency, silent use of corrupted rows, intent not
durable before send, audit trail tampering.
"""

from __future__ import annotations

import asyncio
import sqlite3
from collections.abc import Awaitable
from dataclasses import replace
from decimal import Decimal
from pathlib import Path
from typing import TypeVar

import pytest

from tcore.application.errors import (
    ActivePositionExistsError,
    DuplicateOrderIntentError,
    DuplicatePositionError,
    OptimisticLockError,
    OrderNotFoundError,
    PositionNotFoundError,
    StorageError,
)
from tcore.application.ports import (
    AuditRecord,
    AuditSource,
    OrderIntent,
    OrderStatus,
    OrderStatusUpdate,
    StateRepositoryPort,
)
from tcore.domain import fsm, ids
from tcore.domain.errors import InvariantViolationError, StateCorruptionError
from tcore.domain.model import Position, PositionState, new_pending_position
from tcore.domain.quantize import Fill, SymbolFilters
from tcore.infrastructure.sqlite_repo import SqliteStateRepository

T = TypeVar("T")
STRAT = "moonstrike"
SYM = "BTCUSDT"
T0 = 1_700_000_000_000
FILTERS = SymbolFilters("BTCUSDT", "BTC", "USDT", Decimal("0.00001"), Decimal("0.01"), Decimal("0.00001"), Decimal("5"))


def run(coro: Awaitable[T]) -> T:
    return asyncio.run(coro)  # type: ignore[arg-type]


def pending(signal: str = "sig-1") -> Position:
    return new_pending_position(STRAT, SYM, signal, T0)


def intent(p: Position, leg: ids.Leg = ids.Leg.ENTRY, attempt: int = 0, cid: str | None = None) -> OrderIntent:
    return OrderIntent(
        client_order_id=cid or ids.client_order_id(p.strategy_id, p.symbol, p.signal_id, leg, attempt),
        position_id=p.position_id,
        leg=leg,
        attempt=attempt,
        request_json='{"type":"LIMIT","timeInForce":"IOC"}',
        created_at_ms=T0,
    )


def raw(db: Path) -> sqlite3.Connection:
    return sqlite3.connect(db, isolation_level=None)


async def _open(db: Path) -> SqliteStateRepository:
    repo = SqliteStateRepository(db)
    await repo.initialize()
    return repo


@pytest.fixture
def db(tmp_path: Path) -> Path:
    return tmp_path / "state" / "tcore.sqlite"


# ---- PRAGMAs and connection lifecycle -------------------------------------------


def test_pragmas_are_really_applied_on_disk(db: Path) -> None:
    async def scenario() -> dict[str, object]:
        async with SqliteStateRepository(db) as repo:
            await repo.insert_position(pending())
            return await repo.verify_pragmas()

    assert run(scenario()) == {"journal_mode": "wal", "synchronous": 2, "foreign_keys": 1, "busy_timeout": 5000}
    assert db.exists()
    with raw(db) as c:
        assert c.execute("PRAGMA journal_mode").fetchone()[0] == "wal"  # persisted in file header


def test_single_connection_reused_without_reopen(db: Path) -> None:
    async def scenario() -> bool:
        async with SqliteStateRepository(db) as repo:
            first = repo._conn
            await repo.insert_position(pending())
            await repo.get_position(pending().position_id)
            await repo.append_audit(AuditRecord(T0, AuditSource.STRATEGY, "{}", True, None))
            return repo._conn is first

    assert run(scenario())


def test_repository_satisfies_port(db: Path) -> None:
    assert isinstance(SqliteStateRepository(db), StateRepositoryPort)


def test_closed_repository_rejects_calls(db: Path) -> None:
    async def scenario() -> None:
        repo = await _open(db)
        await repo.close()
        await repo.close()  # idempotent
        with pytest.raises(StorageError):
            await repo.get_active_positions()

    run(scenario())


def test_data_survives_restart(db: Path) -> None:
    p = pending()

    async def write() -> None:
        async with SqliteStateRepository(db) as repo:
            await repo.insert_position(p)

    async def read() -> Position | None:
        async with SqliteStateRepository(db) as repo:
            return await repo.get_position(p.position_id)

    run(write())
    assert run(read()) == p


# ---- positions: uniqueness ---------------------------------------------------------


def test_roundtrip_and_duplicate_signal(db: Path) -> None:
    async def scenario() -> None:
        async with SqliteStateRepository(db) as repo:
            p = pending()
            await repo.insert_position(p)
            assert await repo.get_position(p.position_id) == p
            assert await repo.get_position("0" * 32) is None
            with pytest.raises(DuplicatePositionError):
                await repo.insert_position(p)

    run(scenario())


def test_second_active_position_on_same_symbol_rejected(db: Path) -> None:
    async def scenario() -> None:
        async with SqliteStateRepository(db) as repo:
            await repo.insert_position(pending("sig-1"))
            with pytest.raises(ActivePositionExistsError):
                await repo.insert_position(pending("sig-2"))

    run(scenario())


def _abandoned(p: Position) -> Position:
    return fsm.transition(p, fsm.EntryAbandoned("test"), T0 + 1)


def _fill(qty: str) -> Fill:
    return Fill(Decimal(qty), Decimal("60000"), Decimal("0"), "USDT")


def _steps_to_abandoned(p: Position) -> list[Position]:
    return [_abandoned(p)]


def _steps_to_dust(p: Position) -> list[Position]:
    return [fsm.transition(p, fsm.EntryResolved((_fill("0.00001"),), FILTERS), T0 + 1)]


def _steps_to_closed(p: Position) -> list[Position]:
    f = fsm.transition(p, fsm.EntryResolved((_fill("0.01"),), FILTERS), T0 + 1)
    pr = fsm.transition(f, fsm.ProtectionSubmitted(Decimal("59000.00"), Decimal("62000.00"), FILTERS), T0 + 2)
    return [f, pr, fsm.transition(pr, fsm.ExitFilled(), T0 + 3)]


@pytest.mark.parametrize(
    "steps,terminal",
    [(_steps_to_abandoned, "ABANDONED"), (_steps_to_dust, "DUST"), (_steps_to_closed, "CLOSED")],
)
def test_new_position_allowed_after_terminal(db: Path, steps, terminal: str) -> None:
    async def scenario() -> None:
        async with SqliteStateRepository(db) as repo:
            current = pending("sig-1")
            await repo.insert_position(current)
            for nxt in steps(current):
                await repo.update_position(nxt, current.version)
                current = nxt
            assert (await repo.get_position(current.position_id)).state.value == terminal
            await repo.insert_position(pending("sig-2"))
            assert [x.signal_id for x in await repo.get_active_positions()] == ["sig-2"]

    run(scenario())


# ---- positions: optimistic concurrency ----------------------------------------------


def test_stale_version_raises_optimistic_lock(db: Path) -> None:
    async def scenario() -> None:
        async with SqliteStateRepository(db) as repo:
            p = pending()
            await repo.insert_position(p)
            nxt = _abandoned(p)
            await repo.update_position(nxt, expected_version=1)
            with pytest.raises(OptimisticLockError):
                await repo.update_position(nxt, expected_version=1)
            assert (await repo.get_position(p.position_id)).version == 2

    run(scenario())


def test_concurrent_writers_exactly_one_wins(db: Path) -> None:
    async def scenario() -> list[object]:
        async with SqliteStateRepository(db) as repo:
            p = pending()
            await repo.insert_position(p)
            a = _abandoned(p)
            b = fsm.transition(p, fsm.EntryResolved((), FILTERS), T0 + 2)
            return await asyncio.gather(repo.update_position(a, 1), repo.update_position(b, 1), return_exceptions=True)

    results = run(scenario())
    assert sum(r is None for r in results) == 1
    assert sum(isinstance(r, OptimisticLockError) for r in results) == 1


def test_update_requires_next_version_and_sealed_state(db: Path) -> None:
    async def scenario() -> None:
        async with SqliteStateRepository(db) as repo:
            p = pending()
            await repo.insert_position(p)
            nxt = _abandoned(p)
            with pytest.raises(InvariantViolationError):
                await repo.update_position(nxt, expected_version=0)
            with pytest.raises(StateCorruptionError):
                await repo.update_position(replace(nxt, state_hash=""), expected_version=1)
            with pytest.raises(StateCorruptionError):
                await repo.insert_position(replace(pending("sig-9"), state_hash=""))

    run(scenario())


def test_update_missing_position(db: Path) -> None:
    async def scenario() -> None:
        async with SqliteStateRepository(db) as repo:
            with pytest.raises(PositionNotFoundError):
                await repo.update_position(_abandoned(pending()), 1)

    run(scenario())


# ---- positions: corruption detection ------------------------------------------------


@pytest.mark.parametrize(
    "sql",
    [
        "UPDATE positions_state SET net_qty = '5'",
        "UPDATE positions_state SET state_hash = '" + "a" * 64 + "'",
        "UPDATE positions_state SET net_qty = 'not-a-number'",
        "UPDATE positions_state SET version = 7",
    ],
)
def test_direct_row_tampering_is_detected(db: Path, sql: str) -> None:
    p = pending()

    async def setup() -> None:
        async with SqliteStateRepository(db) as repo:
            await repo.insert_position(p)

    run(setup())
    with raw(db) as c:
        c.execute(sql)

    async def read() -> None:
        async with SqliteStateRepository(db) as repo:
            with pytest.raises(StateCorruptionError):
                await repo.get_position(p.position_id)
            with pytest.raises(StateCorruptionError):
                await repo.get_active_positions()

    run(read())


# ---- order journal -----------------------------------------------------------------


def test_intent_is_committed_before_return(db: Path) -> None:
    p = pending()
    i = intent(p)

    async def scenario() -> None:
        async with SqliteStateRepository(db) as repo:
            await repo.insert_position(p)
            await repo.record_order_intent(i)
            # independent connection sees the committed row while repo is still open
            with raw(db) as c:
                row = c.execute("SELECT status FROM order_journal WHERE client_order_id = ?", (i.client_order_id,)).fetchone()
            assert row == ("INTENT",)

    run(scenario())


def test_duplicate_intent_and_slot_rejected(db: Path) -> None:
    async def scenario() -> None:
        async with SqliteStateRepository(db) as repo:
            p = pending()
            await repo.insert_position(p)
            await repo.record_order_intent(intent(p))
            with pytest.raises(DuplicateOrderIntentError):
                await repo.record_order_intent(intent(p))
            other_cid = ids.client_order_id(STRAT, SYM, "unrelated", ids.Leg.ENTRY, 0)
            with pytest.raises(DuplicateOrderIntentError):
                await repo.record_order_intent(intent(p, cid=other_cid))

    run(scenario())


def test_intent_for_unknown_position_rejected(db: Path) -> None:
    async def scenario() -> None:
        async with SqliteStateRepository(db) as repo:
            with pytest.raises(PositionNotFoundError):
                await repo.record_order_intent(intent(pending()))

    run(scenario())


def test_position_update_with_intent_is_atomic(db: Path) -> None:
    async def scenario() -> None:
        async with SqliteStateRepository(db) as repo:
            p = pending()
            await repo.insert_position(p)
            await repo.record_order_intent(intent(p))
            with pytest.raises(DuplicateOrderIntentError):
                await repo.update_position_with_intent(_abandoned(p), 1, intent(p))
            assert (await repo.get_position(p.position_id)).version == 1  # rolled back
            nxt = _abandoned(p)
            await repo.update_position_with_intent(nxt, 1, intent(p, leg=ids.Leg.EMERGENCY))
            assert (await repo.get_position(p.position_id)).version == 2
            assert len(await repo.get_orders_for_position(p.position_id)) == 2

    run(scenario())


def test_order_status_update_and_read(db: Path) -> None:
    async def scenario() -> None:
        async with SqliteStateRepository(db) as repo:
            p = pending()
            i = intent(p)
            await repo.insert_position(p)
            await repo.record_order_intent(i)
            await repo.update_order_status(
                OrderStatusUpdate(i.client_order_id, OrderStatus.FILLED, "12345", Decimal("0.01"), None, T0 + 5)
            )
            (entry,) = await repo.get_orders_for_position(p.position_id)
            assert entry.status is OrderStatus.FILLED
            assert entry.executed_qty == Decimal("0.01")
            assert entry.leg is ids.Leg.ENTRY
            with pytest.raises(OrderNotFoundError):
                await repo.update_order_status(
                    OrderStatusUpdate("tcr_" + "0" * 32, OrderStatus.NOT_FOUND, None, Decimal("0"), None, T0)
                )

    run(scenario())


# ---- audit ---------------------------------------------------------------------------


def test_audit_accepts_passed_and_rejected(db: Path) -> None:
    async def scenario() -> list[int]:
        async with SqliteStateRepository(db) as repo:
            a = await repo.append_audit(AuditRecord(T0, AuditSource.STRATEGY, '{"x":1}', True, None))
            b = await repo.append_audit(AuditRecord(T0, AuditSource.AI_PROPOSAL, '{"x":2}', False, "HARDWARE_REJECT"))
            return [a, b]

    a, b = run(scenario())
    assert b > a
    with raw(db) as c:
        rows = c.execute("SELECT guardrails_passed, reject_code FROM decision_audit_log ORDER BY id").fetchall()
    assert rows == [(1, None), (0, "HARDWARE_REJECT")]


def test_audit_triggers_block_update_and_delete(db: Path) -> None:
    async def setup() -> None:
        async with SqliteStateRepository(db) as repo:
            await repo.append_audit(AuditRecord(T0, AuditSource.OPERATOR, "{}", False, "HARDWARE_REJECT"))

    run(setup())
    with raw(db) as c:
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            c.execute("UPDATE decision_audit_log SET reject_code = NULL, guardrails_passed = 1")
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            c.execute("DELETE FROM decision_audit_log")
        assert c.execute("SELECT count(*) FROM decision_audit_log").fetchone()[0] == 1


@pytest.mark.parametrize(
    "passed,code",
    [(0, None), (1, "HARDWARE_REJECT"), (2, None)],
)
def test_audit_check_constraints_in_sql(db: Path, passed: int, code: str | None) -> None:
    async def setup() -> None:
        async with SqliteStateRepository(db):
            pass

    run(setup())
    with raw(db) as c, pytest.raises(sqlite3.IntegrityError):
        c.execute(
            "INSERT INTO decision_audit_log (ts_ms, source, payload_json, guardrails_passed, reject_code) "
            "VALUES (1, 'STRATEGY', '{}', ?, ?)",
            (passed, code),
        )


@pytest.mark.parametrize(
    "kwargs",
    [
        {"guardrails_passed": True, "reject_code": "HARDWARE_REJECT"},
        {"guardrails_passed": False, "reject_code": None},
        {"guardrails_passed": False, "reject_code": "bad code"},
        {"payload_json": "{not json"},
        {"guardrails_passed": 1},
    ],
)
def test_audit_record_validation(kwargs: dict) -> None:
    base = {"ts_ms": T0, "source": AuditSource.STRATEGY, "payload_json": "{}", "guardrails_passed": True, "reject_code": None}
    base.update(kwargs)
    with pytest.raises(InvariantViolationError):
        AuditRecord(**base)


def test_state_enum_values_match_schema_check() -> None:
    schema = (Path(__file__).parents[2] / "src/tcore/infrastructure/schema.sql").read_text()
    for state in PositionState:
        assert f"'{state.value}'" in schema
    for status in OrderStatus:
        assert f"'{status.value}'" in schema


def test_count_orders_with_status_and_id_preserved(db: Path) -> None:
    async def body() -> None:
        repo = await _open(db)
        p = pending()
        i = intent(p)
        await repo.insert_position_with_intent(p, i)
        assert await repo.count_orders_with_status(OrderStatus.INTENT) == 1
        await repo.update_order_status(OrderStatusUpdate(i.client_order_id, OrderStatus.ACKED, "42", Decimal(0), None, T0))
        await repo.update_order_status(OrderStatusUpdate(i.client_order_id, OrderStatus.UNKNOWN, None, Decimal(0), None, T0))
        assert await repo.count_orders_with_status(OrderStatus.UNKNOWN) == 1
        (entry,) = await repo.get_orders_for_position(p.position_id)
        assert entry.exchange_order_id == "42"  # None never erases a known id
        await repo.close()

    run(body())


def test_insert_with_intent_rejects_foreign_intent(db: Path) -> None:
    async def body() -> None:
        repo = await _open(db)
        p, other = pending("a"), pending("b")
        with pytest.raises(InvariantViolationError):
            await repo.insert_position_with_intent(p, intent(other))
        assert await repo.get_active_positions() == ()
        await repo.close()

    run(body())


def test_entry_intent_and_audit_commit_atomically(db: Path) -> None:
    async def body() -> None:
        repo = await _open(db)
        a, b = pending("a"), new_pending_position(STRAT, "ETHUSDT", "b", T0)
        rec = AuditRecord(T0, AuditSource.STRATEGY, '{"x":1}', True, None)
        audit_id = await repo.insert_position_with_intent(a, intent(a), rec)
        assert isinstance(audit_id, int)
        # duplicate cid -> the whole tx rolls back: no position, no audit row
        with pytest.raises(DuplicateOrderIntentError):
            await repo.insert_position_with_intent(b, intent(b, cid=intent(a).client_order_id), rec)
        assert [p.symbol for p in await repo.get_active_positions()] == [SYM]
        assert len(await repo.recent_audit(10)) == 1
        assert (await repo.list_orders_with_status(OrderStatus.INTENT))[0].client_order_id == intent(a).client_order_id
        with pytest.raises(ValueError):
            await repo.recent_audit(0)
        await repo.close()

    run(body())


# ---- exchange order id / OCO list id preservation -----------------------------------


def test_update_order_status_none_keeps_journaled_exchange_id(db: Path) -> None:
    """A later journaling pass without an exchange id (e.g. ACK with None, TCORE-AUD-1.9
    companion) must never wipe the previously stored exchange order id / OCO list id."""

    async def scenario() -> tuple[str | None, str]:
        async with SqliteStateRepository(db) as repo:
            p = pending()
            list_cid = ids.client_order_id(p.strategy_id, p.symbol, p.signal_id, ids.Leg.PROTECT_OCO, 0)
            await repo.insert_position(p)
            await repo.record_order_intent(intent(p, ids.Leg.PROTECT_OCO, 0, list_cid))
            await repo.update_order_status(OrderStatusUpdate(list_cid, OrderStatus.ACKED, "777", Decimal(0), None, T0 + 1))
            await repo.update_order_status(OrderStatusUpdate(list_cid, OrderStatus.ACKED, None, Decimal(0), None, T0 + 2))
            row = (await repo.get_orders_for_position(p.position_id))[0]
            return row.exchange_order_id, row.status.value

    assert run(scenario()) == ("777", "ACKED")
