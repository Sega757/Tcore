"""SQLite adapter for the account-risk ledger (TCORE-AUD-1.1).

The table DDL lives in schema.sql and is applied idempotently with the rest of
the storage schema. Writes are injected through the repository's single writer
thread (execute_write runs inside BEGIN IMMEDIATE ... COMMIT). Money is stored
as canonical Decimal text and summed in Python Decimal; SQLite SUM(TEXT) can
coerce values to REAL and is therefore deliberately avoided.
"""

from __future__ import annotations

import sqlite3
from collections.abc import Awaitable, Callable
from decimal import Decimal, InvalidOperation

ReadFn = Callable[[str, tuple[object, ...]], Awaitable[tuple[tuple[object, ...], ...]]]
WriteFn = Callable[[str, tuple[object, ...]], Awaitable[int]]


class RiskLedgerError(RuntimeError):
    """Ledger invariant violated (unknown reservation, settle conflict)."""


class DuplicateReservationError(RiskLedgerError):
    """A reservation for this position_id already exists."""


def _money(raw: object, what: str) -> Decimal:
    """Parse a stored decimal string; a non-string cell is corruption, fail closed."""
    if isinstance(raw, bytes):
        raw = raw.decode("ascii")
    if not isinstance(raw, str):
        raise RiskLedgerError(f"{what}: expected decimal text, got {type(raw).__name__}")
    try:
        value = Decimal(raw)
    except InvalidOperation as exc:
        raise RiskLedgerError(f"{what}: invalid stored decimal {raw!r}") from exc
    if not value.is_finite():
        raise RiskLedgerError(f"{what}: non-finite stored decimal {raw!r}")
    return value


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
        for row in rows:
            total += _money(row[0], "notional_quote")
        return total

    async def realized_pnl_today_quote(self, quote_asset: str, day_start_ms: int) -> Decimal:
        rows = await self._read(
            "SELECT realized_pnl_quote FROM account_risk_reservation "
            "WHERE quote_asset = ? AND status = 'SETTLED' AND closed_ts_ms >= ?",
            (quote_asset, day_start_ms),
        )
        total = Decimal("0")
        for row in rows:
            if row[0] is None:
                raise RiskLedgerError("SETTLED reservation has NULL realized_pnl_quote")
            total += _money(row[0], "realized_pnl_quote")
        return total

    async def open_position_count(self, quote_asset: str) -> int:
        rows = await self._read(
            "SELECT COUNT(*) FROM account_risk_reservation WHERE quote_asset = ? AND status = 'OPEN'",
            (quote_asset,),
        )
        if not rows:
            raise RiskLedgerError("COUNT query returned no row")
        value = rows[0][0]
        if isinstance(value, bool) or not isinstance(value, int):
            raise RiskLedgerError(f"COUNT returned non-integer {type(value).__name__}")
        return value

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

    async def snapshot(self, quote_asset: str, day_start_ms: int) -> tuple[Decimal, Decimal, int]:
        """One coherent read of (realized P&L today, open exposure, open positions).

        Reads run on the single storage thread, so the three values are mutually
        consistent as of one serialized point in time.
        """
        pnl = await self.realized_pnl_today_quote(quote_asset, day_start_ms)
        exposure = await self.open_exposure_quote(quote_asset)
        count = await self.open_position_count(quote_asset)
        return pnl, exposure, count

    async def reserve(self, position_id: str, quote_asset: str, notional_quote: Decimal, now_ms: int) -> None:
        """Standalone reservation write.

        Production entry flow never calls this: it reserves atomically inside
        insert_position_with_intent. Kept for operator/recovery tooling.
        """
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
            "UPDATE account_risk_reservation SET status = 'RELEASED', closed_ts_ms = ? WHERE position_id = ? AND status = 'OPEN'",
            (now_ms, position_id),
        )
        if changed != 1:
            raise RiskLedgerError(f"reservation {position_id} changed concurrently during release")

    async def settle(self, position_id: str, realized_pnl_quote: Decimal, now_ms: int) -> None:
        """Standalone settlement. Production close paths settle atomically with the
        FSM transition via update_position_with_settlement; this remains for
        operator reconciliation of pre-existing inconsistencies."""
        row = await self._status_row(position_id)
        if row is None:
            raise RiskLedgerError(f"unknown reservation: {position_id}")
        status, pnl_raw = row[0], row[1]
        if status == "SETTLED":
            same = False
            if isinstance(pnl_raw, str):
                try:
                    same = Decimal(pnl_raw) == realized_pnl_quote
                except InvalidOperation:
                    same = False
            if same:
                return
            raise RiskLedgerError(f"settle conflict for {position_id}: {pnl_raw!r} vs {realized_pnl_quote}")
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
