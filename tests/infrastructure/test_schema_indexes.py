"""TCORE-AUD-1.13/1.9: the UNKNOWN_ORDERS gate must not scan the whole journal.

The check uses a bound parameter (status = ?); SQLite's planner cannot apply a
partial index to a parameterized predicate, so the schema ships a FULL index on
order_journal(status) and these tests prove it is actually used.
"""

import sqlite3
from decimal import Decimal
from pathlib import Path

import pytest

from tcore.application.ports import OrderIntent, OrderStatus, OrderStatusUpdate
from tcore.domain import ids
from tcore.domain.model import new_pending_position
from tcore.infrastructure.sqlite_repo import SCHEMA_PATH, SqliteStateRepository
from tests.application.fakes import STRATEGY, SYMBOL, T0, cid


async def _seed_unknown_order(repo: SqliteStateRepository, db: Path) -> None:
    position = new_pending_position(STRATEGY, SYMBOL, "sig-idx", T0)
    intent = OrderIntent(cid("sig-idx", ids.Leg.ENTRY), position.position_id, ids.Leg.ENTRY, 0, "{}", T0)
    await repo.insert_position_with_intent(position, intent)
    await repo.update_order_status(OrderStatusUpdate(intent.client_order_id, OrderStatus.UNKNOWN, None, Decimal(0), None, T0 + 1))


def _plan(conn: sqlite3.Connection, sql: str, params: tuple[object, ...]) -> str:
    return " | ".join(row[3] for row in conn.execute("EXPLAIN QUERY PLAN " + sql, params))


def _open_probe_conn(db: Path) -> sqlite3.Connection:
    return sqlite3.connect(db)


@pytest.mark.asyncio
async def test_count_orders_with_status_uses_index_with_parameter(tmp_path: Path) -> None:
    """The production UNKNOWN_ORDERS gate: parameterized count must SEARCH, not SCAN."""
    db = tmp_path / "tcore.sqlite"
    repo = SqliteStateRepository(db)
    await repo.initialize()
    try:
        await _seed_unknown_order(repo, db)

        def probe() -> tuple[int, str]:
            conn = _open_probe_conn(db)
            try:
                count = conn.execute(
                    "SELECT count(*) FROM order_journal WHERE status = ?", (OrderStatus.UNKNOWN.value,)
                ).fetchone()[0]
                plan = _plan(conn, "SELECT count(*) FROM order_journal WHERE status = ?", (OrderStatus.UNKNOWN.value,))
                return int(count), plan
            finally:
                conn.close()

        count, plan = await repo._run(probe)
        assert count == 1
        assert "ix_order_journal_status" in plan, f"index not used with a bound parameter: {plan}"
        assert "SCAN" not in plan
    finally:
        await repo.close()


@pytest.mark.asyncio
async def test_audit_ts_index_exists_and_is_used_for_time_ranges(tmp_path: Path) -> None:
    db = tmp_path / "tcore.sqlite"
    repo = SqliteStateRepository(db)
    await repo.initialize()
    try:

        def probe() -> tuple[bool, str]:
            conn = _open_probe_conn(db)
            try:
                indexes = {row[1] for row in conn.execute("PRAGMA index_list('decision_audit_log')")}
                # a populated table: time-range reads search the ts index (append-only, no updates)
                rows = [(T0 + i, "STRATEGY", "{}", 1, None) for i in range(3000)]
                conn.executemany(
                    "INSERT INTO decision_audit_log (ts_ms, source, payload_json, guardrails_passed, reject_code) "
                    "VALUES (?, ?, ?, ?, ?)",
                    rows,
                )
                conn.commit()
                plan = _plan(
                    conn,
                    "SELECT id, ts_ms FROM decision_audit_log WHERE ts_ms >= ?",
                    (T0 + 1_000_000,),
                )
                return "ix_decision_audit_log_ts" in indexes, plan
            finally:
                conn.close()

        has_index, plan = await repo._run(probe)
        assert has_index
        assert "ix_decision_audit_log_ts" in plan, f"time-range read does not use the ts index: {plan}"
        assert "SCAN" not in plan
    finally:
        await repo.close()


def test_schema_ships_plain_index_on_order_journal_status() -> None:
    """Regression guard: no partial index (a partial index cannot serve status = ?)."""
    schema = SCHEMA_PATH.read_text(encoding="utf-8")
    assert "CREATE INDEX IF NOT EXISTS ix_order_journal_status ON order_journal(status);" in schema
    assert "WHERE status" not in schema.split("ix_order_journal_status")[1].split(";")[0]
