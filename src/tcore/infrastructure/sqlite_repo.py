"""SQLite implementation of StateRepositoryPort.

One long-lived connection, owned by a single-worker executor thread: every
read/write is serialized through that thread (no reopen, no thread churn).
Transactions are explicit (BEGIN IMMEDIATE ... COMMIT) with synchronous=FULL,
so a returned write is durable on disk.
"""

from __future__ import annotations

import asyncio
import sqlite3
from collections.abc import Callable, Sequence
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import TypeVar

from tcore.application.errors import (
    ActivePositionExistsError,
    DuplicateOrderIntentError,
    DuplicatePositionError,
    OptimisticLockError,
    OrderNotFoundError,
    PositionNotFoundError,
    RiskSettlementError,
    StorageConfigurationError,
    StorageError,
)
from tcore.application.ports import (
    AuditRecord,
    AuditSource,
    OrderIntent,
    OrderJournalEntry,
    OrderStatus,
    OrderStatusUpdate,
    RiskReservation,
)
from tcore.domain import ids
from tcore.domain.errors import DomainError, InvariantViolationError, StateCorruptionError
from tcore.domain.model import Position, PositionState
from tcore.domain.quantize import require_decimal

T = TypeVar("T")

SCHEMA_VERSION = 1
SCHEMA_PATH = Path(__file__).with_name("schema.sql")
EXPECTED_PRAGMAS: dict[str, object] = {
    "journal_mode": "wal",
    "synchronous": 2,  # FULL
    "foreign_keys": 1,
    "busy_timeout": 5000,
}
_TERMINAL = ("CLOSED", "ABANDONED", "DUST")


def _dec(value: Decimal | None) -> str | None:
    return None if value is None else str(value)


def _map_integrity(exc: sqlite3.IntegrityError) -> StorageError:
    msg = str(exc)
    if "positions_state.position_id" in msg or "positions_state.strategy_id" in msg:
        return DuplicatePositionError(msg)
    if "positions_state.symbol" in msg:
        return ActivePositionExistsError(msg)
    if "order_journal.client_order_id" in msg or "order_journal.position_id" in msg:
        return DuplicateOrderIntentError(msg)
    if "FOREIGN KEY" in msg:
        return PositionNotFoundError(msg)
    return StorageError(f"integrity: {msg}")


class SqliteStateRepository:
    def __init__(self, db_path: Path) -> None:
        self._db_path = Path(db_path)
        self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="tcore-sqlite")
        self._conn: sqlite3.Connection | None = None
        self._closed = False

    # ---- lifecycle -----------------------------------------------------------

    async def initialize(self) -> None:
        await self._run(self._open)
        await self.verify_pragmas()

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        try:
            await asyncio.get_running_loop().run_in_executor(self._executor, self._close_conn)
        finally:
            self._executor.shutdown(wait=True)

    async def __aenter__(self) -> SqliteStateRepository:
        await self.initialize()
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.close()

    async def verify_pragmas(self) -> dict[str, object]:
        return await self._run(self._verify_pragmas)

    # ---- positions -------------------------------------------------------------

    async def insert_position(self, position: Position) -> None:
        self._require_sealed(position)
        await self._run(lambda: self._tx(lambda c: self._insert_position(c, position)))

    async def insert_position_with_intent(
        self,
        position: Position,
        intent: OrderIntent,
        audit: AuditRecord | None = None,
        risk: RiskReservation | None = None,
    ) -> int | None:
        """Atomic, one fsync: new PENDING_BUY row + ENTRY write-ahead intent (+ decision audit)
        + the account-risk reservation (TCORE-AUD-1.1). The reservation is never a separate
        transaction: a crash cannot leave a reservation without a position or vice versa.

        Returns the audit row id when an audit record is given.
        """
        self._require_sealed(position)
        if intent.position_id != position.position_id:
            raise InvariantViolationError("intent belongs to another position")
        if risk is not None and risk.position_id != position.position_id:
            raise InvariantViolationError("risk reservation belongs to another position")

        def work(c: sqlite3.Connection) -> int | None:
            self._insert_position(c, position)
            self._insert_intent(c, intent)
            if risk is not None:
                self._insert_reservation(c, risk)
            return None if audit is None else self._insert_audit(c, audit)

        return await self._run(lambda: self._tx(work))

    async def update_position_with_settlement(
        self, position: Position, expected_version: int, realized_pnl_quote: Decimal, now_ms: int
    ) -> None:
        """Atomic: FSM step to a terminal state + fixation of realized daily P&L (TCORE-AUD-1.1).

        A crash between the position close and the ledger write is impossible by construction.
        """
        self._require_next_version(position, expected_version)
        require_decimal("realized_pnl_quote", realized_pnl_quote)

        def work(c: sqlite3.Connection) -> None:
            self._update_position(c, position, expected_version)
            self._settle_reservation(c, position.position_id, realized_pnl_quote, now_ms)

        await self._run(lambda: self._tx(work))

    async def update_position_with_release(self, position: Position, expected_version: int, now_ms: int) -> None:
        """Atomic: FSM step to a terminal state + release of the risk reservation."""
        self._require_next_version(position, expected_version)

        def work(c: sqlite3.Connection) -> None:
            self._update_position(c, position, expected_version)
            self._release_reservation(c, position.position_id, now_ms)

        await self._run(lambda: self._tx(work))

    async def count_orders_with_status(self, status: OrderStatus) -> int:
        def read() -> int:
            row = self._c().execute("SELECT count(*) FROM order_journal WHERE status = ?", (status.value,)).fetchone()
            return int(row[0])

        return await self._run(read)

    async def update_position(self, position: Position, expected_version: int) -> None:
        self._require_next_version(position, expected_version)
        await self._run(lambda: self._tx(lambda c: self._update_position(c, position, expected_version)))

    async def update_position_with_intent(self, position: Position, expected_version: int, intent: OrderIntent) -> None:
        """Atomic: FSM step + write-ahead order intent in one transaction."""
        self._require_next_version(position, expected_version)
        if intent.position_id != position.position_id:
            raise InvariantViolationError("intent belongs to another position")

        def work(c: sqlite3.Connection) -> None:
            self._update_position(c, position, expected_version)
            self._insert_intent(c, intent)

        await self._run(lambda: self._tx(work))

    async def get_position(self, position_id: str) -> Position | None:
        def read() -> Position | None:
            row = self._c().execute("SELECT * FROM positions_state WHERE position_id = ?", (position_id,)).fetchone()
            return None if row is None else self._row_to_position(row)

        return await self._run(read)

    async def get_active_positions(self) -> tuple[Position, ...]:
        def read() -> tuple[Position, ...]:
            rows = (
                self._c()
                .execute(
                    "SELECT * FROM positions_state WHERE state NOT IN (?, ?, ?) ORDER BY created_at_ms, position_id",
                    _TERMINAL,
                )
                .fetchall()
            )
            return tuple(self._row_to_position(r) for r in rows)

        return await self._run(read)

    # ---- order journal ----------------------------------------------------------

    async def record_order_intent(self, intent: OrderIntent) -> None:
        """Returns only after the INTENT row is committed (synchronous=FULL)."""
        await self._run(lambda: self._tx(lambda c: self._insert_intent(c, intent)))

    async def update_order_status(self, update: OrderStatusUpdate) -> None:
        """A None exchange_order_id keeps the previously journaled id (never erases it)."""

        def work(c: sqlite3.Connection) -> None:
            cur = c.execute(
                "UPDATE order_journal SET status = ?, exchange_order_id = COALESCE(?, exchange_order_id), executed_qty = ?, "
                "error_code = ?, updated_at_ms = ? WHERE client_order_id = ?",
                (
                    update.status.value,
                    update.exchange_order_id,
                    str(update.executed_qty),
                    update.error_code,
                    update.updated_at_ms,
                    update.client_order_id,
                ),
            )
            if cur.rowcount == 0:
                raise OrderNotFoundError(update.client_order_id)

        await self._run(lambda: self._tx(work))

    async def get_orders_for_position(self, position_id: str) -> tuple[OrderJournalEntry, ...]:
        def read() -> tuple[OrderJournalEntry, ...]:
            rows = (
                self._c()
                .execute(
                    "SELECT * FROM order_journal WHERE position_id = ? ORDER BY created_at_ms, leg, attempt",
                    (position_id,),
                )
                .fetchall()
            )
            return tuple(self._row_to_entry(r) for r in rows)

        return await self._run(read)

    # ---- audit ------------------------------------------------------------------

    async def list_orders_with_status(self, status: OrderStatus) -> tuple[OrderJournalEntry, ...]:
        def read() -> tuple[OrderJournalEntry, ...]:
            rows = (
                self._c()
                .execute("SELECT * FROM order_journal WHERE status = ? ORDER BY created_at_ms, client_order_id", (status.value,))
                .fetchall()
            )
            return tuple(self._row_to_entry(r) for r in rows)

        return await self._run(read)

    async def recent_audit(self, limit: int) -> tuple[tuple[int, AuditRecord], ...]:
        """Most recent audit rows, newest first, as (id, record)."""
        if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1:
            raise ValueError("limit must be a positive int")

        def read() -> tuple[tuple[int, AuditRecord], ...]:
            rows = (
                self._c()
                .execute(
                    "SELECT id, ts_ms, source, payload_json, guardrails_passed, reject_code "
                    "FROM decision_audit_log ORDER BY id DESC LIMIT ?",
                    (limit,),
                )
                .fetchall()
            )
            return tuple(
                (
                    int(r["id"]),
                    AuditRecord(
                        ts_ms=r["ts_ms"],
                        source=AuditSource(r["source"]),
                        payload_json=r["payload_json"],
                        guardrails_passed=bool(r["guardrails_passed"]),
                        reject_code=r["reject_code"],
                    ),
                )
                for r in rows
            )

        return await self._run(read)

    async def append_audit(self, record: AuditRecord) -> int:
        return await self._run(lambda: self._tx(lambda c: self._insert_audit(c, record)))

    @staticmethod
    def _insert_audit(c: sqlite3.Connection, record: AuditRecord) -> int:
        cur = c.execute(
            "INSERT INTO decision_audit_log (ts_ms, source, payload_json, guardrails_passed, reject_code) VALUES (?, ?, ?, ?, ?)",
            (
                record.ts_ms,
                record.source.value,
                record.payload_json,
                1 if record.guardrails_passed else 0,
                record.reject_code,
            ),
        )
        row_id = cur.lastrowid
        if row_id is None:
            raise StorageError("audit insert returned no row id")
        return row_id

    # ---- generic parameterized access (risk ledger, operator tooling) -------------

    async def execute_read(self, sql: str, params: Sequence[object] = ()) -> tuple[tuple[object, ...], ...]:
        """Run a read-only statement on the storage thread; rows as plain tuples."""

        def read() -> tuple[tuple[object, ...], ...]:
            return tuple(tuple(row) for row in self._c().execute(sql, tuple(params)).fetchall())

        return await self._run(read)

    async def execute_write(self, sql: str, params: Sequence[object] = ()) -> int:
        """Run one statement inside BEGIN IMMEDIATE ... COMMIT; returns affected rowcount."""

        def write() -> int:
            return self._tx(lambda c: c.execute(sql, tuple(params)).rowcount)

        return await self._run(write)

    # ---- internals (executor thread only) ---------------------------------------

    async def _run(self, fn: Callable[[], T]) -> T:
        if self._closed:
            raise StorageError("repository is closed")
        return await asyncio.get_running_loop().run_in_executor(self._executor, fn)

    def _c(self) -> sqlite3.Connection:
        if self._conn is None:
            raise StorageError("repository is not initialized")
        return self._conn

    def _open(self) -> None:
        if self._conn is not None:
            return
        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(self._db_path, isolation_level=None, check_same_thread=False, timeout=5.0)
        conn.row_factory = sqlite3.Row
        try:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=FULL")
            conn.execute("PRAGMA foreign_keys=ON")
            conn.execute("PRAGMA busy_timeout=5000")
            conn.executescript(SCHEMA_PATH.read_text(encoding="utf-8"))
            rows = conn.execute("SELECT version FROM schema_version").fetchall()
            if not rows:
                conn.execute("INSERT INTO schema_version (version) VALUES (?)", (SCHEMA_VERSION,))
            elif len(rows) != 1 or rows[0]["version"] != SCHEMA_VERSION:
                raise StorageConfigurationError(f"unsupported schema_version {[r['version'] for r in rows]}")
        except Exception:
            conn.close()
            raise
        self._conn = conn

    def _close_conn(self) -> None:
        if self._conn is not None:
            self._conn.close()
            self._conn = None

    def _verify_pragmas(self) -> dict[str, object]:
        conn = self._c()
        actual: dict[str, object] = {}
        for name, expected in EXPECTED_PRAGMAS.items():
            value = conn.execute(f"PRAGMA {name}").fetchone()[0]
            if isinstance(value, str):
                value = value.lower()
            actual[name] = value
            if value != expected:
                raise StorageConfigurationError(f"PRAGMA {name}={value!r}, expected {expected!r}")
        return actual

    def _tx(self, work: Callable[[sqlite3.Connection], T]) -> T:
        conn = self._c()
        conn.execute("BEGIN IMMEDIATE")
        try:
            result = work(conn)
        except sqlite3.IntegrityError as exc:
            conn.execute("ROLLBACK")
            raise _map_integrity(exc) from exc
        except BaseException:
            conn.execute("ROLLBACK")
            raise
        conn.execute("COMMIT")
        return result

    @staticmethod
    def _require_sealed(position: Position) -> None:
        if not position.verify_integrity():
            raise StateCorruptionError(f"refusing to persist unsealed position {position.position_id}")

    def _require_next_version(self, position: Position, expected_version: int) -> None:
        self._require_sealed(position)
        if isinstance(expected_version, bool) or not isinstance(expected_version, int):
            raise InvariantViolationError("expected_version must be int")
        if position.version != expected_version + 1:
            raise InvariantViolationError(
                f"position.version {position.version} must equal expected_version+1 ({expected_version + 1})"
            )

    @staticmethod
    def _insert_position(c: sqlite3.Connection, p: Position) -> None:
        # SQLite does not guarantee which UNIQUE constraint fires first; check identity explicitly
        if c.execute("SELECT 1 FROM positions_state WHERE position_id = ?", (p.position_id,)).fetchone():
            raise DuplicatePositionError(f"position {p.position_id} already exists")
        c.execute(
            "INSERT INTO positions_state (position_id, strategy_id, symbol, signal_id, state, net_qty, "
            "stop_price, take_price, version, state_hash, created_at_ms, updated_at_ms) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                p.position_id,
                p.strategy_id,
                p.symbol,
                p.signal_id,
                p.state.value,
                str(p.net_qty),
                _dec(p.stop_price),
                _dec(p.take_price),
                p.version,
                p.state_hash,
                p.created_at_ms,
                p.updated_at_ms,
            ),
        )

    @staticmethod
    def _update_position(c: sqlite3.Connection, p: Position, expected_version: int) -> None:
        cur = c.execute(
            "UPDATE positions_state SET state = ?, net_qty = ?, stop_price = ?, take_price = ?, "
            "version = ?, state_hash = ?, updated_at_ms = ? WHERE position_id = ? AND version = ?",
            (
                p.state.value,
                str(p.net_qty),
                _dec(p.stop_price),
                _dec(p.take_price),
                p.version,
                p.state_hash,
                p.updated_at_ms,
                p.position_id,
                expected_version,
            ),
        )
        if cur.rowcount == 0:
            exists = c.execute("SELECT 1 FROM positions_state WHERE position_id = ?", (p.position_id,)).fetchone()
            if exists is None:
                raise PositionNotFoundError(p.position_id)
            raise OptimisticLockError(f"position {p.position_id} is not at version {expected_version}")

    @staticmethod
    def _insert_intent(c: sqlite3.Connection, i: OrderIntent) -> None:
        c.execute(
            "INSERT INTO order_journal (client_order_id, position_id, leg, attempt, status, request_json, "
            "exchange_order_id, executed_qty, error_code, created_at_ms, updated_at_ms) "
            "VALUES (?, ?, ?, ?, ?, ?, NULL, '0', NULL, ?, ?)",
            (
                i.client_order_id,
                i.position_id,
                i.leg.value,
                i.attempt,
                OrderStatus.INTENT.value,
                i.request_json,
                i.created_at_ms,
                i.created_at_ms,
            ),
        )

    @staticmethod
    def _insert_reservation(c: sqlite3.Connection, r: RiskReservation) -> None:
        c.execute(
            "INSERT INTO account_risk_reservation "
            "(position_id, quote_asset, notional_quote, status, reserved_ts_ms) "
            "VALUES (?, ?, ?, 'OPEN', ?)",
            (r.position_id, r.quote_asset, str(r.notional_quote), r.reserved_at_ms),
        )

    @staticmethod
    def _settle_reservation(c: sqlite3.Connection, position_id: str, pnl: Decimal, now_ms: int) -> None:
        cur = c.execute(
            "UPDATE account_risk_reservation SET status = 'SETTLED', realized_pnl_quote = ?, closed_ts_ms = ? "
            "WHERE position_id = ? AND status = 'OPEN'",
            (str(pnl), now_ms, position_id),
        )
        if cur.rowcount == 0:
            raise RiskSettlementError(f"no OPEN reservation for position {position_id}")

    @staticmethod
    def _release_reservation(c: sqlite3.Connection, position_id: str, now_ms: int) -> None:
        cur = c.execute(
            "UPDATE account_risk_reservation SET status = 'RELEASED', closed_ts_ms = ? WHERE position_id = ? AND status = 'OPEN'",
            (now_ms, position_id),
        )
        if cur.rowcount == 0:
            raise RiskSettlementError(f"no OPEN reservation for position {position_id}")

    @staticmethod
    def _row_to_position(row: sqlite3.Row) -> Position:
        """Any malformed row is corruption: fail closed."""
        try:
            position = Position(
                position_id=row["position_id"],
                strategy_id=row["strategy_id"],
                symbol=row["symbol"],
                signal_id=row["signal_id"],
                state=PositionState(row["state"]),
                net_qty=Decimal(row["net_qty"]),
                stop_price=None if row["stop_price"] is None else Decimal(row["stop_price"]),
                take_price=None if row["take_price"] is None else Decimal(row["take_price"]),
                version=row["version"],
                created_at_ms=row["created_at_ms"],
                updated_at_ms=row["updated_at_ms"],
                state_hash=row["state_hash"],
            )
        except (DomainError, InvalidOperation, ValueError, TypeError) as exc:
            raise StateCorruptionError(f"malformed row {row['position_id']!r}: {exc}") from exc
        if not position.verify_integrity():
            raise StateCorruptionError(f"state_hash mismatch for position {position.position_id}")
        return position

    @staticmethod
    def _row_to_entry(row: sqlite3.Row) -> OrderJournalEntry:
        try:
            return OrderJournalEntry(
                client_order_id=row["client_order_id"],
                position_id=row["position_id"],
                leg=ids.Leg(row["leg"]),
                attempt=row["attempt"],
                status=OrderStatus(row["status"]),
                request_json=row["request_json"],
                exchange_order_id=row["exchange_order_id"],
                executed_qty=Decimal(row["executed_qty"]),
                error_code=row["error_code"],
                created_at_ms=row["created_at_ms"],
                updated_at_ms=row["updated_at_ms"],
            )
        except (InvalidOperation, ValueError) as exc:
            raise StorageError(f"malformed journal row {row['client_order_id']!r}: {exc}") from exc
