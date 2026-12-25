"""Risk tests: account caps, admission contract, recovery, decimal P&L and fee valuation."""

import asyncio
import sqlite3
from decimal import Decimal

import pytest

from tcore.application.account_risk import (
    AccountRiskGate,
    PnlFill,
    ReservationRequest,
    RiskLimits,
    RiskRejectCode,
    UnpricedCommissionError,
    UnsettledTerminalReservationError,
    parse_account_risk_limits,
    realized_pnl_quote,
)
from tcore.domain.quantize import Fill
from tcore.infrastructure.account_risk_repo import (
    DuplicateReservationError,
    RiskLedgerError,
    SqliteAccountRiskLedger,
)

NOW = 1_700_000_000_000
DAY = NOW - (NOW % 86_400_000)

_RESERVATION_DDL = """
CREATE TABLE IF NOT EXISTS account_risk_reservation (
  position_id      TEXT PRIMARY KEY,
  quote_asset      TEXT NOT NULL CHECK (length(quote_asset) BETWEEN 2 AND 12),
  notional_quote   TEXT NOT NULL,
  status           TEXT NOT NULL CHECK (status IN ('OPEN','RELEASED','SETTLED')),
  reserved_ts_ms   INTEGER NOT NULL CHECK (reserved_ts_ms >= 0),
  closed_ts_ms     INTEGER CHECK (closed_ts_ms IS NULL OR closed_ts_ms >= 0),
  realized_pnl_quote TEXT,
  CHECK ((status = 'SETTLED' AND realized_pnl_quote IS NOT NULL AND closed_ts_ms IS NOT NULL)
      OR (status IN ('OPEN','RELEASED')))
);
CREATE INDEX IF NOT EXISTS ix_risk_reservation_open ON account_risk_reservation(quote_asset, status);
CREATE INDEX IF NOT EXISTS ix_risk_reservation_settled ON account_risk_reservation(quote_asset, closed_ts_ms);
"""


def _ledger():
    conn = sqlite3.connect(":memory:")
    conn.executescript(_RESERVATION_DDL)
    conn.execute("CREATE TABLE positions_state (position_id TEXT PRIMARY KEY, state TEXT NOT NULL)")
    conn.commit()

    async def read(sql, params):
        return conn.execute(sql, params).fetchall()

    async def write(sql, params):
        conn.execute("BEGIN IMMEDIATE")
        try:
            cur = conn.execute(sql, params)
            conn.execute("COMMIT")
            return cur.rowcount
        except BaseException:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise

    return SqliteAccountRiskLedger(read=read, write=write), conn


def _limits(exposure="1000", daily="100", positions=20):
    return RiskLimits(Decimal(exposure), Decimal(daily), positions)


def _req(pid, notional="100", symbol=None, quote="USDT"):
    return ReservationRequest(pid, symbol or f"{pid}USDT", quote, Decimal(notional), NOW, DAY)


def _fill(qty, price, commission, asset):
    return Fill(Decimal(qty), Decimal(price), Decimal(commission), asset)


async def _admit(gate, ledger, request):
    """Admission contract mirror: decide under the gate lock, persist in the same critical section."""
    async with gate.admission(request) as decision:
        if decision.allowed:
            await ledger.reserve(request.position_id, request.quote_asset, request.notional_quote, request.now_ms)
        return decision


def test_evaluate_and_atomic_admission_reserve():
    async def scenario():
        ledger, _ = _ledger()
        gate = AccountRiskGate(ledger, _limits())
        assert (await _admit(gate, ledger, _req("p1", "0.1"))).allowed
        assert (await _admit(gate, ledger, _req("p2", "0.2"))).allowed
        assert await ledger.open_exposure_quote("USDT") == Decimal("0.3")

    asyncio.run(scenario())


def test_evaluate_is_pure_read():
    async def scenario():
        ledger, _ = _ledger()
        gate = AccountRiskGate(ledger, _limits())
        decision = await gate.evaluate(_req("p1"))
        assert decision.allowed
        assert await ledger.open_reservation_ids("USDT") == ()  # nothing persisted by evaluate alone

    asyncio.run(scenario())


def test_exposure_cap_rejects_without_extra_reservation():
    async def scenario():
        ledger, _ = _ledger()
        gate = AccountRiskGate(ledger, _limits(exposure="150"))
        assert (await _admit(gate, ledger, _req("p1", "100"))).allowed
        decision = await _admit(gate, ledger, _req("p2", "100"))
        assert not decision.allowed
        assert decision.reject_code is RiskRejectCode.ACCOUNT_EXPOSURE_LIMIT
        assert await ledger.open_exposure_quote("USDT") == Decimal("100")

    asyncio.run(scenario())


def test_max_open_positions_blocks():
    async def scenario():
        ledger, _ = _ledger()
        gate = AccountRiskGate(ledger, _limits(positions=1))
        assert (await _admit(gate, ledger, _req("p1"))).allowed
        decision = await _admit(gate, ledger, _req("p2"))
        assert not decision.allowed
        assert decision.reject_code is RiskRejectCode.MAX_OPEN_POSITIONS

    asyncio.run(scenario())


def test_daily_loss_limit_blocks_next_entry_at_boundary():
    async def scenario():
        ledger, _ = _ledger()
        gate = AccountRiskGate(ledger, _limits(daily="100"))
        assert (await _admit(gate, ledger, _req("p1"))).allowed
        await gate.settle("p1", Decimal("-100"), NOW)
        decision = await _admit(gate, ledger, _req("p2"))
        assert not decision.allowed
        assert decision.reject_code is RiskRejectCode.DAILY_LOSS_LIMIT

    asyncio.run(scenario())


def test_daily_loss_below_boundary_still_allows():
    async def scenario():
        ledger, _ = _ledger()
        gate = AccountRiskGate(ledger, _limits(daily="100"))
        assert (await _admit(gate, ledger, _req("p1"))).allowed
        await gate.settle("p1", Decimal("-99.99"), NOW)
        assert (await _admit(gate, ledger, _req("p2"))).allowed

    asyncio.run(scenario())


def test_release_is_idempotent_and_frees_exposure():
    async def scenario():
        ledger, _ = _ledger()
        gate = AccountRiskGate(ledger, _limits())
        assert (await _admit(gate, ledger, _req("p1"))).allowed
        await gate.release("p1", NOW)
        await gate.release("p1", NOW)
        assert await ledger.open_exposure_quote("USDT") == Decimal("0")
        assert await ledger.open_position_count("USDT") == 0

    asyncio.run(scenario())


def test_settle_idempotence_uses_decimal_value_not_string_format():
    async def scenario():
        ledger, _ = _ledger()
        gate = AccountRiskGate(ledger, _limits())
        assert (await _admit(gate, ledger, _req("p1"))).allowed
        await gate.settle("p1", Decimal("5.50"), NOW)
        await gate.settle("p1", Decimal("5.5"), NOW)
        with pytest.raises(RiskLedgerError):
            await gate.settle("p1", Decimal("9"), NOW)

    asyncio.run(scenario())


def test_settle_released_reservation_raises():
    async def scenario():
        ledger, _ = _ledger()
        gate = AccountRiskGate(ledger, _limits())
        assert (await _admit(gate, ledger, _req("p1"))).allowed
        await gate.release("p1", NOW)
        with pytest.raises(RiskLedgerError):
            await gate.settle("p1", Decimal("1"), NOW)

    asyncio.run(scenario())


def test_duplicate_reservation_raises():
    async def scenario():
        ledger, _ = _ledger()
        gate = AccountRiskGate(ledger, _limits())
        assert (await _admit(gate, ledger, _req("p1"))).allowed
        with pytest.raises(DuplicateReservationError):
            await ledger.reserve("p1", "USDT", Decimal("1"), NOW)

    asyncio.run(scenario())


def test_release_unknown_reservation_raises():
    async def scenario():
        ledger, _ = _ledger()
        gate = AccountRiskGate(ledger, _limits())
        with pytest.raises(RiskLedgerError):
            await gate.release("missing", NOW)

    asyncio.run(scenario())


def test_startup_reconcile_releases_only_missing_or_abandoned_positions():
    async def scenario():
        ledger, conn = _ledger()
        gate = AccountRiskGate(ledger, _limits())
        for pid in ("orphan", "abandoned", "active"):
            assert (await _admit(gate, ledger, _req(pid))).allowed
        conn.execute("INSERT INTO positions_state VALUES ('abandoned', 'ABANDONED')")
        conn.execute("INSERT INTO positions_state VALUES ('active', 'PENDING_BUY')")
        conn.commit()
        released = await gate.reconcile_startup(["USDT"], NOW)
        assert set(released) == {"orphan", "abandoned"}
        assert await ledger.open_reservation_ids("USDT") == ("active",)

    asyncio.run(scenario())


def test_closed_open_reservation_is_not_silently_released():
    async def scenario():
        ledger, conn = _ledger()
        gate = AccountRiskGate(ledger, _limits())
        assert (await _admit(gate, ledger, _req("closed"))).allowed
        conn.execute("INSERT INTO positions_state VALUES ('closed', 'CLOSED')")
        conn.commit()
        with pytest.raises(UnsettledTerminalReservationError):
            await gate.reconcile_startup(["USDT"], NOW)
        assert await ledger.open_reservation_ids("USDT") == ("closed",)

    asyncio.run(scenario())


def test_dust_open_reservation_requires_operator_resolution():
    async def scenario():
        ledger, conn = _ledger()
        gate = AccountRiskGate(ledger, _limits())
        assert (await _admit(gate, ledger, _req("dust"))).allowed
        conn.execute("INSERT INTO positions_state VALUES ('dust', 'DUST')")
        conn.commit()
        with pytest.raises(UnsettledTerminalReservationError):
            await gate.reconcile_startup(["USDT"], NOW)

    asyncio.run(scenario())


def test_quote_assets_are_isolated_assumption():
    async def scenario():
        ledger, _ = _ledger()
        gate = AccountRiskGate(ledger, _limits(exposure="100"))
        assert (await _admit(gate, ledger, _req("p1", "100", quote="USDT"))).allowed
        assert (await _admit(gate, ledger, _req("p2", "100", quote="USDC"))).allowed
        assert await ledger.open_exposure_quote("USDT") == Decimal("100")
        assert await ledger.open_exposure_quote("USDC") == Decimal("100")

    asyncio.run(scenario())


def test_forty_signal_storm_twenty_symbols_never_exceeds_cap():
    async def scenario():
        ledger, _ = _ledger()
        gate = AccountRiskGate(ledger, _limits(exposure="1000", positions=20))
        requests = [_req(f"p{i}", "100", symbol=f"S{i % 20}USDT") for i in range(40)]
        decisions = await asyncio.gather(*(_admit(gate, ledger, request) for request in requests))
        allowed = [decision for decision in decisions if decision.allowed]
        assert len(allowed) == 10
        assert all(
            decision.reject_code is RiskRejectCode.ACCOUNT_EXPOSURE_LIMIT for decision in decisions if not decision.allowed
        )
        assert await ledger.open_exposure_quote("USDT") == Decimal("1000")
        assert await ledger.open_position_count("USDT") == 10

    asyncio.run(scenario())


def test_snapshot_reflects_ledger_and_headroom():
    async def scenario():
        ledger, _ = _ledger()
        gate = AccountRiskGate(ledger, _limits(exposure="500", daily="100", positions=2))
        assert (await _admit(gate, ledger, _req("p1", "120"))).allowed
        await gate.settle("p1", Decimal("-30"), NOW)
        assert (await _admit(gate, ledger, _req("p2", "80"))).allowed
        snap = await gate.snapshot("USDT", NOW)
        assert snap.quote_asset == "USDT"
        assert snap.day_start_ms == DAY
        assert snap.realized_pnl_today_quote == Decimal("-30")
        assert snap.open_exposure_quote == Decimal("80")
        assert snap.open_positions == 1
        assert not snap.daily_loss_breached
        assert snap.exposure_headroom_quote == Decimal("420")
        assert snap.positions_headroom == 1
        assert '"open_positions":1' in snap.as_json()

    asyncio.run(scenario())


def test_snapshot_daily_loss_flag_at_boundary():
    async def scenario():
        ledger, _ = _ledger()
        gate = AccountRiskGate(ledger, _limits(daily="100"))
        assert (await _admit(gate, ledger, _req("p1"))).allowed
        await gate.settle("p1", Decimal("-100"), NOW)
        snap = await gate.snapshot("USDT", NOW)
        assert snap.daily_loss_breached
        # settlement books the loss AND frees the reserved exposure: headroom is back to the cap
        assert snap.exposure_headroom_quote == Decimal("1000")

    asyncio.run(scenario())


def test_float_notional_rejected_at_boundary():
    with pytest.raises(TypeError):
        ReservationRequest("p1", "BTCUSDT", "USDT", 100.0, NOW, DAY)


def test_zero_notional_rejected():
    with pytest.raises(ValueError):
        _req("p1", "0")


def test_reservation_day_must_be_utc_midnight():
    with pytest.raises(ValueError, match="UTC midnight"):
        ReservationRequest("p1", "BTCUSDT", "USDT", Decimal("10"), NOW, DAY + 1)


def test_realized_pnl_quote_asset_commissions():
    entry = [PnlFill(_fill("1", "100", "0.1", "USDT"))]
    exit_ = [PnlFill(_fill("1", "110", "0.11", "USDT"))]
    assert realized_pnl_quote(entry, exit_, "USDT", "BTC") == Decimal("9.79")


def test_entry_base_fee_is_not_double_counted_when_exit_qty_is_net():
    entry = [PnlFill(_fill("1", "100", "0.001", "BTC"))]
    exit_ = [PnlFill(_fill("0.999", "110", "0", "USDT"))]
    assert realized_pnl_quote(entry, exit_, "USDT", "BTC") == Decimal("9.89")


def test_exit_base_fee_is_valued_at_exit_fill_price():
    entry = [PnlFill(_fill("1", "100", "0", "USDT"))]
    exit_ = [PnlFill(_fill("0.999", "110", "0.001", "BTC"))]
    assert realized_pnl_quote(entry, exit_, "USDT", "BTC") == Decimal("9.78")


def test_third_asset_fee_without_execution_time_quote_rate_fails_closed():
    entry = [PnlFill(_fill("1", "100", "0", "USDT"))]
    exit_ = [PnlFill(_fill("1", "110", "0.05", "BNB"))]
    with pytest.raises(UnpricedCommissionError):
        realized_pnl_quote(entry, exit_, "USDT", "BTC")


def test_third_asset_fee_uses_per_fill_execution_time_valuation():
    entry = [PnlFill(_fill("1", "100", "0", "USDT"))]
    exit_ = [PnlFill(_fill("1", "110", "0.05", "BNB"), Decimal("10"))]
    pnl = realized_pnl_quote(entry, exit_, "USDT", "BTC")
    assert pnl == Decimal("0.00")


def test_third_asset_fee_values_each_fill_independently():
    entry = [PnlFill(_fill("1", "100", "0.01", "BNB"), Decimal("1.80"))]
    exit_ = [PnlFill(_fill("1", "110", "0.02", "BNB"), Decimal("4.40"))]
    pnl = realized_pnl_quote(entry, exit_, "USDT", "BTC")
    assert pnl == Decimal("3.80")


def test_realized_pnl_empty_fills_rejected():
    with pytest.raises(ValueError):
        realized_pnl_quote([], [PnlFill(_fill("1", "1", "0", "USDT"))], "USDT", "BTC")


def test_parse_account_risk_limits_valid_strings():
    limits = parse_account_risk_limits(
        {
            "max_account_exposure_quote": "1000",
            "max_daily_loss_quote": "100",
            "max_open_positions": "10",
        }
    )
    assert limits.max_account_exposure_quote == Decimal("1000")
    assert limits.max_open_positions == 10


def test_parse_account_risk_limits_rejects_float_missing_unknown_and_envelope():
    base = {
        "max_account_exposure_quote": "1000",
        "max_daily_loss_quote": "100",
        "max_open_positions": "10",
    }
    with pytest.raises(ValueError):
        parse_account_risk_limits({**base, "max_daily_loss_quote": 100.0})
    with pytest.raises(ValueError):
        parse_account_risk_limits({"max_account_exposure_quote": "1000"})
    with pytest.raises(ValueError):
        parse_account_risk_limits({**base, "extra": "1"})
    with pytest.raises(ValueError):
        parse_account_risk_limits({**base, "max_account_exposure_quote": "99999"})
    with pytest.raises(ValueError):
        parse_account_risk_limits({**base, "max_open_positions": "1.5"})
