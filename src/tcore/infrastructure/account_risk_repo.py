"""SQLite adapter for the account-risk ledger (TCORE-AUD-1.1).

Writes are injected through the repository's single writer thread. Money is
stored as canonical Decimal text and summed in Python Decimal; SQLite SUM(TEXT)
can coerce values to REAL and is therefore deliberately avoided.
"""
from __future__ import annotations

import sqlite3
from collections.abc import Awaitable, Callable, Sequence
from decimal import Decimal, InvalidOperation

ReadFn = Callable[[str, tuple[object, ...]], Awaitable[Sequence[tuple[object, ...]]]]
WriteFn = Callable[[str, tuple[object, ...]], Awaitable[int]]

SCHEMA_STATEMENTS: tuple[str, ...] = (
    """CREATE TABLE IF NOT EXISTS account_risk_reservation (
        position_id TEXT PRIMARY KEY,
        quote_asset TEXT NOT NULL CHECK (length(quote_asset) BETWEEN 2 AND 12),
        notional_quote TEXT NOT NULL,
        status TEXT NOT NULL CHECK (status IN ('OPEN','RELEASED','SETTLED')),
        reserved_ts_ms INTEGER NOT NULL CHECK (reserved_ts_ms >= 0),
        closed_ts_ms INTEGER CHECK (closed_ts_ms IS NULL OR closed_ts_ms >= 0),
        realized_pnl_quote TEXT
    )""",
    """CREATE INDEX IF NOT EXISTS ix_risk_reservation_open
        ON account_risk_reservation(quote_asset, status) WHERE status = 'OPEN'""",
    """CREATE INDEX IF NOT EXISTS ix_risk_reservation_settled_ts
        ON account_risk_reservation(quote_asset, closed_ts_ms) WHERE status = 'SETTLED'""",
)
ACCOUNT_RISK_SCHEMA_SQL = ";\n".join(SCHEMA_STATEMENTS) + ";\n"


class RiskLedgerError(RuntimeError):
    """Ledger invariant violated (unknown reservation, settle conflict)."""


class DuplicateReservationError(RiskLedgerError):
    """A reservation for this position_id already exists."""


async def ensure_schema(write: WriteFn) -> None:
    for statement in SCHEMA_STATEMENTS:
        await write(statement, ())


class SqliteAccountRiskLedger:
    def __init__(self, read: ReadFn, write: WriteFn) -> None:
        self._read = read
        self._write = write

    async def open_exposure_quote(self, quote_asset: str) -> Decimal:
        rows = await self._read(
            "SELECT notional_quote FROM account_risk_reservation WHERE quote_asset = ? AND status = 'OPEN'",
            (quote_asset,),
        )
        total = Decimal("0")
        for (raw,) in rows:
            try:
                total += Decimal(str(raw))
            except InvalidOperation as exc:
                raise RiskLedgerError(f"invalid stored notional {raw!r}") from exc
        return total

    async def realized_pnl_today_quote(self, quote_asset: str, day_start_ms: int) -> Decimal:
        rows = await self._read(
            "SELECT realized_pnl_quote FROM account_risk_reservation "
            "WHERE quote_asset = ? AND status = 'SETTLED' AND closed_ts_ms >= ?",
            (quote_asset, day_start_ms),
        )
        total = Decimal("0")
        for (raw,) in rows:
            if raw is None:
                raise RiskLedgerError("SETTLED reservation has NULL realized_pnl_quote")
            try:
                total += Decimal(str(raw))
            except InvalidOperation as exc:
                raise RiskLedgerError(f"invalid stored realized P&L {raw!r}") from exc
        return total

    async def open_position_count(self, quote_asset: str) -> int:
        rows = await self._read(
            "SELECT COUNT(*) FROM account_risk_reservation WHERE quote_asset = ? AND status = 'OPEN'",
            (quote_asset,),
        )
        if not rows:
            raise RiskLedgerError("COUNT query returned no row")
        return int(rows[0][0])

    async def open_reservation_ids(self, quote_asset: str) -> tuple[str, ...]:
        rows = await self._read(
            "SELECT position_id FROM account_risk_reservation WHERE quote_asset = ? AND status = 'OPEN'",
            (quote_asset,),
        )
        return tuple(str(row[0]) for row in rows)

    async def position_states(self) -> dict[str, str]:
        """Read all position states, including terminal rows, for safe startup recovery."""
        rows = await self._read("SELECT position_id, state FROM positions_state", ())
        return {str(row[0]): str(row[1]) for row in rows}

    async def reserve(self, position_id: str, quote_asset: str, notional_quote: Decimal, now_ms: int) -> None:
        try:
            await self._write(
                "INSERT INTO account_risk_reservation "
                "(position_id, quote_asset, notional_quote, status, reserved_ts_ms) "
                "VALUES (?, ?, ?, 'OPEN', ?)",
                (position_id, quote_asset, str(notional_quote), now_ms),
            )
        except sqlite3.IntegrityError as exc:
            raise DuplicateReservationError(position_id) from exc

    async def _status_row(self, position_id: str) -> tuple[object, ...] | None:
        rows = await self._read(
            "SELECT status, realized_pnl_quote FROM account_risk_reservation WHERE position_id = ?",
            (position_id,),
        )
        return rows[0] if rows else None

    async def release(self, position_id: str, now_ms: int) -> None:
        row = await self._status_row(position_id)
        if row is None:
            raise RiskLedgerError(f"unknown reservation: {position_id}")
        if row[0] != "OPEN":
            return
        changed = await self._write(
            "UPDATE account_risk_reservation SET status = 'RELEASED', closed_ts_ms = ? "
            "WHERE position_id = ? AND status = 'OPEN'",
            (now_ms, position_id),
        )
        if changed != 1:
            raise RiskLedgerError(f"reservation {position_id} changed concurrently during release")

    async def settle(self, position_id: str, realized_pnl_quote: Decimal, now_ms: int) -> None:
        row = await self._status_row(position_id)
        if row is None:
            raise RiskLedgerError(f"unknown reservation: {position_id}")
        status, pnl_raw = row[0], row[1]
        if status == "SETTLED":
            try:
                same = Decimal(str(pnl_raw)) == realized_pnl_quote
            except InvalidOperation:
                same = False
            if same:
                return
            raise RiskLedgerError(f"settle conflict for {position_id}: {pnl_raw} vs {realized_pnl_quote}")
        if status == "RELEASED":
            raise RiskLedgerError(
                f"cannot settle released reservation {position_id}; a later fill requires operator reconciliation"
            )
        changed = await self._write(
            "UPDATE account_risk_reservation SET status = 'SETTLED', realized_pnl_quote = ?, closed_ts_ms = ? "
            "WHERE position_id = ? AND status = 'OPEN'",
            (str(realized_pnl_quote), now_ms, position_id),
        )
        if changed != 1:
            raise RiskLedgerError(f"reservation {position_id} changed concurrently during settle")
