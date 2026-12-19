# Hardening v0.2.0 — integration patch guide

**Status legend:** `READY FOR REVIEW` means the patch is grounded in a public upstream anchor but still needs application and tests on a real checkout. `BLOCKED` means do not merge/wire it as a claimed invariant until the required design work and tests are complete.

This file is not an automatic patcher. It describes edits against the upstream repository inspected on 2026-12-19. Re-open each target file at the exact commit you intend to change; upstream `main` can move.

## P1 — Monotonic clock for elapsed time (`TCORE-AUD-1.12`)

**Status: READY FOR REVIEW.** Confirmed current code uses `now_ms()` (wall clock) for tick age and the 429 pause deadline.

### 1. `src/tcore/infrastructure/clock.py`

Add:

```python
def monotonic_ms(self) -> int:
    """Monotonic milliseconds for elapsed-time decisions only."""
    return time.monotonic_ns() // 1_000_000
```

Keep `now_ms()` for UTC epoch timestamps, Binance signatures, and audit/calendar fields. Do not silently change the meaning of `now_ms()`.

### 2. `src/tcore/application/ports.py`

Add `monotonic_ms() -> int` to `ClockPort`.

For `BookTick`, retain `received_at_ms` as wall-clock metadata and add `received_monotonic_ms`. Validate both as non-negative integers. Change `age_ms(now_ms)` to calculate from `received_monotonic_ms` only.

### 3. `src/tcore/infrastructure/binance/mapping.py`

Extend `parse_book_ticker(...)` with a `received_monotonic_ms` argument and pass it into `BookTick(...)`.

### 4. `src/tcore/infrastructure/binance/ws.py`

At receipt, call both clock domains once and pass both values:

```python
wall_ms = self._clock.now_ms()
monotonic_ms = self._clock.monotonic_ms()
tick = mapping.parse_book_ticker(data, self._symbol, wall_ms, monotonic_ms)
```

### 5. `src/tcore/application/process_tick.py`

Use `self._clock.monotonic_ms()` for `_is_stale()` and for stale-age metadata. Do not change wall-clock audit timestamp fields.

### 6. `src/tcore/application/coordinator.py`

Use `monotonic_ms()` both when setting the 429 deadline and when comparing it in `refresh()`:

```python
self._rate_limited_until_ms = max(
    self._rate_limited_until_ms,
    self._clock.monotonic_ms() + pause,
)
```

### Required migration search

Before committing, enumerate every constructor, parser call, and clock fake. Do not rely on this checklist alone:

```bash
grep -RIn "BookTick(" src tests
grep -RIn "parse_book_ticker(" src tests
grep -RIn "class .*Clock\|def now_ms" tests
```

Add tests for all fakes and constructors. Include a fake-clock regression where wall clock moves backwards but monotonic time advances; an old tick must remain stale. Also assert that mixing/backwards monotonic readings fails rather than being clamped.

---

## P2 — Additive SQLite indexes (`TCORE-AUD-1.13`, `TCORE-AUD-1.9`)

**Status: READY FOR REVIEW.** These are additive indexes; the upstream schema script is applied during repository open. Do not bump the schema version unless you add a corresponding migration/versioning path.

Append to `src/tcore/infrastructure/schema.sql`:

```sql
-- Entry gate: count UNKNOWN order journal rows without scanning history.
CREATE INDEX IF NOT EXISTS idx_order_journal_unknown
    ON order_journal(status)
    WHERE status = 'UNKNOWN';

-- Operator/audit time-range queries.
CREATE INDEX IF NOT EXISTS ix_audit_ts
    ON decision_audit_log(ts_ms);
```

Regression checks:

```sql
EXPLAIN QUERY PLAN
SELECT count(*) FROM order_journal WHERE status = ?; -- bind OrderStatus.UNKNOWN.value

EXPLAIN QUERY PLAN
SELECT * FROM decision_audit_log WHERE ts_ms >= ? ORDER BY ts_ms;
```

A local check on SQLite 3.46.1 selected the covering partial index for both literal `status='UNKNOWN'` and the parameterized equality `status=?`. Verify the query planner uses the expected index on the actual SQLite version used by the project. A query-plan string can differ across SQLite versions; test the indexed access property, not an unnecessarily brittle exact full string.

---

## P3 — Account-risk gate integration (`TCORE-AUD-1.1`)

**Status: BLOCKED.**

Do **not** mark account-level daily-loss protection as implemented by simply applying the old P3 draft. The new modules are available in this overlay, but full integration has material crash/accounting gaps.

### Verified integration prerequisites

1. `config.py` currently accepts exactly the root keys `bounds` and `params`; `AppConfig` and `RuntimeSettings` do not have `account_risk`. The sample JSON in the proposal will currently be rejected.
2. `AccountRiskGate.try_reserve()` creates a separate durable reservation before `insert_position_with_intent()`. This is **not one transaction** and adds a separate storage commit. A crash in between leaves an orphan reservation. That case is safe only if startup reconciliation releases it without releasing a reservation belonging to an unsettled position.
3. The old startup recovery based only on active-position IDs could release a reservation for a CLOSED position after a crash between position close and P&L settlement. The reviewed module instead requires `position_states()` and stops on OPEN reservations belonging to CLOSED/DUST positions.
4. The prior draft settled only one close path. All terminal paths must be handled: ordinary protected exit, startup `MARK_CLOSED`, emergency close, operator CLOSE, ABANDONED, and DUST/residual exposure.
5. Close-state persistence and risk settlement must become atomic in one repository transaction or be replayable using a durable, idempotent settlement intent. A separate close commit followed by a separate settlement commit can undercount daily loss after a crash.
6. Third-asset commissions must be valued per execution, not with one timeless conversion rate. `realized_pnl_quote()` now accepts `PnlFill` wrappers. Every third-asset commission must carry an explicit **quote value of that fill's full commission**; a missing value fails closed. Do not infer a quote value from one timeless exchange rate.
7. Limits are currently per quote asset; no USDT↔USDC or other FX aggregation exists. Do not claim one cross-account quote-currency exposure cap.

### Integration work still required

- Add optional `account_risk` to AppConfig/RuntimeSettings and update strict JSON root-key validation. Parse numeric config values into Decimal strings; reject bool/float/NaN/Infinity and unknown keys.
- Add account-risk schema creation at repository initialization using `ensure_schema()`.
- Implement `risk_read` and `risk_write` through the existing SQLite single-writer executor. `risk_write` must use a transaction with guaranteed rollback on failure, propagate `sqlite3.IntegrityError` to the risk adapter, and never open a second writer connection.
- Wire the gate before entry intent creation. Release a reservation only after a definitive zero-fill/ABANDONED outcome; unknown order outcomes must remain reserved until reconciliation.
- During startup, reconcile ledger reservations against **all** stored position states, not only active positions.
- Provide settlement for every terminal close path and prove crash replay with fault-injection tests.
- Resolve quote-asset commission valuation and partial-close aggregation before enabling the daily-loss limit.
- Add tests on the real repository adapter and actual production `Fill` type; the fixture in this archive is not a replacement.

### Minimum acceptance suite before unblocking P3

- Crash after reserve but before ENTRY intent: orphan reservation safely released.
- Crash after ENTRY intent, before response: reservation retained while intent is unresolved.
- Crash after fill, before OCO: reservation remains open.
- Crash after exchange close, before local close: startup reconciliation settles exactly once.
- Crash after local close, before ledger settlement: startup reconciliation replays the settlement exactly once.
- Emergency close and operator CLOSE both settle exactly once.
- DUST cannot be treated as zero exposure without explicit accounting/operator handling.
- Third-asset fee valuation is fill-time-specific; missing valuation halts settlement.
- Parallel cross-symbol entry storm cannot exceed configured limit.
- Full suite passes on Python 3.12.

Until all are green, treat the account-risk gate as **experimental scaffolding**, not an enforced loss limit.

---

## P4 — Explicit geo-block and reconcile error categories (`TCORE-AUD-1.6`, `TCORE-AUD-1.8`)

**Status: READY FOR REVIEW.** Keep the response fail-closed; do not propose changing IP/egress location to evade a restriction.

### `src/tcore/application/errors.py`

Add an explicit halting error:

```python
class ExchangeGeoBlockedError(ExchangeError):
    """HTTP 451: the exchange reports a legal/geographic restriction."""

    code = "EXCHANGE_GEOBLOCKED"
    halts = True
```

### `src/tcore/infrastructure/binance/rest.py`

Import the new error and add an explicit `status == 451` branch in `_handle_response()` before generic protocol handling. Since the current handler is static, no conversion to an instance method is required for P4 alone.

```python
if status == 451:
    raise ExchangeGeoBlockedError(f"{where}: HTTP 451 restricted")
```

### `src/tcore/application/startup_reconcile.py`

The old proposed patch called `handle_error()` first for every exception, then tried to assign a specialised reconcile code only if the coordinator was not already halted. This is incorrect: `handle_error()` may already set `UNEXPECTED_ERROR`, `STATE_CORRUPTION`, `EXCHANGE_BAN`, or `CLOCK_DRIFT`.

Classify local storage/domain errors before generic handling, while preserving the special integrity error:

```python
except (ExchangeError, StorageError, DomainError) as exc:
    if isinstance(exc, StateIntegrityError):
        await self._coordinator.handle_error(exc, self._exchange)
    elif isinstance(exc, StorageError):
        await self._coordinator.halt(
            "RECONCILE_FAILED_STORAGE",
            f"{symbol}: {type(exc).__name__}: {exc}",
        )
    elif isinstance(exc, DomainError):
        await self._coordinator.halt(
            "RECONCILE_FAILED_DOMAIN",
            f"{symbol}: {type(exc).__name__}: {exc}",
        )
    else:
        await self._coordinator.handle_error(exc, self._exchange)
        if not self._coordinator.is_halted:
            await self._coordinator.halt(
                "RECONCILE_FAILED_EXCHANGE",
                f"{symbol}: {type(exc).__name__}: {exc}",
            )
```

Verify import paths for `StorageError` and `StateIntegrityError` at the target commit. Add one regression test per class and ensure `STATE_CORRUPTION`, `EXCHANGE_BAN`, and failed clock resync retain their own halt codes.

---

## P5 — Proactive rate-budget wiring (`TCORE-AUD-1.2`)

**Status: READY FOR REVIEW with stated limitations.**

The reviewed `RateLimitBudget` API is:

- `observe_headers(headers, observed_at_monotonic_ms)`
- `note_rate_limit(now_monotonic_ms, retry_after_ms)`
- `should_degrade(now_monotonic_ms)`

It tracks `REQUEST_WEIGHT` and `ORDERS` independently. It does not cover every possible server-side limit (`RAW_REQUESTS`, other products, shared IP consumers, or account activity from other processes).

### REST adapter

- Add optional `budget` to `BinanceSpotRestClient` constructor and store it.
- Reuse the client's injected monotonic source (the same one passed to `TimeSync`) for response observation timestamps.
- Convert `_handle_response` from static to instance method so it can observe `headers`; it is called as `self._handle_response(...)` today.
- On every response, before raising a typed status error, call `budget.observe_headers(headers, monotonic_ms())` when a budget is configured.
- Add `get_rate_limits()` using the public `GET /api/v3/exchangeInfo` call with no symbol and extract the `rateLimits` array via `mapping.as_object(...)`.
- Keep `REQUEST_WEIGHT` (IP-based) and `ORDERS` (account unfilled-order count) as separate maps.
- Replace the old integer-only `_retry_after_ms()` with the reviewed `parse_retry_after_ms()` for a present header. If the header is absent, return `None` so the coordinator's documented fallback applies. Binance documents `Retry-After` in seconds; order-limit 429 can omit it.

### Coordinator

- Introduce a small application-side protocol exposing `should_degrade(now_monotonic_ms)` and `note_rate_limit(now_monotonic_ms, retry_after_ms)`.
- Store an optional rate budget in `EngineCoordinator`.
- In `note_rate_limit()`, calculate the pause with monotonic time, retain the maximum deadline, and pass the same deadline to the budget.
- In `refresh()`, add/remove a dedicated `WEIGHT_BUDGET` reason based on `budget.should_degrade(monotonic_ms)`; do not clear an unrelated `RATE_LIMIT` reason.

### Runner

- Create the budget before constructing REST, inject it into REST and Coordinator.
- After REST is open and `exchangeInfo` is read, populate `weight_limits` from `REQUEST_WEIGHT` and `order_limits` from `ORDERS`.
- Fail closed or explicitly disable this early-warning gate if `exchangeInfo.rateLimits` cannot be parsed; an empty limits map must not be advertised as active protection.

### Required tests

- Parses mixed-case weight and order headers.
- Only `REQUEST_WEIGHT` and `ORDERS` are interpreted for their respective maps.
- 80% threshold triggers a degrade; 79.9% does not.
- Counters expire conservatively after one full interval from last observation.
- `Retry-After` 0.1 seconds rounds up to 100 ms; invalid values use a documented fallback; successive 429s preserve the longest deadline.
- Missing `Retry-After` on an order-count 429 uses the coordinator fallback.
- Clock reversal is rejected.
- A missing/unparseable `exchangeInfo.rateLimits` does not silently report a fully healthy budget.

---

## P6 — POSIX single-instance lock (`TCORE-AUD-1.7`)

**Status: READY FOR REVIEW.**

- Add the reviewed `SingleInstanceLock` module.
- In `Runner.__init__`, add `_instance_lock: SingleInstanceLock | None = None`.
- In `Runner.open()`, acquire the lock **before** constructing/opening `SqliteStateRepository`.
- On startup errors, Runner already calls `close()`; make `close()` exception-safe so the lock is released even if REST or repository close fails.

Required lifecycle structure (adjust to preserve existing error handling and resource order):

```python
async def close(self) -> None:
    try:
        if self.rest is not None:
            await self.rest.close()
            self.rest = None
    finally:
        try:
            if self.repo is not None:
                await self.repo.close()
                self.repo = None
        finally:
            if self._instance_lock is not None:
                self._instance_lock.release()
                self._instance_lock = None
```

Do not unlink the lock file. `flock` is POSIX-specific and local to the host; it is not a distributed coordination mechanism. Add subprocess tests (not only two lock objects in one process) to prove a competing process is refused and the lock is released after process exit. Confirm the DB directory and lock file permissions on the actual service user.

---

## P7 — Direct `yarl` dependency (`TCORE-AUD-1.10`)

**Status: READY FOR REVIEW.**

The current REST adapter imports `yarl.URL` directly, but the project dependency list does not name `yarl`. Add a compatible direct dependency to `pyproject.toml`:

```toml
dependencies = [
  "pydantic>=2.6,<3",
  "aiohttp>=3.11,<4",
  "yarl>=1.9,<2",
]
```

Then generate and commit a real lockfile from the selected resolver/Python target, and run `pip-audit` against the resolved set. This archive does **not** include a lockfile and does not claim an audit result. Retain the upstream Apache-2.0 license; do not introduce a conflicting MIT license file.

---

## Merge gate

For each patch, add a targeted test for the risk it addresses and run the full upstream suite on the declared Python `>=3.12` support version. Until the changes are applied to a clean checkout and all checks pass, the integration state remains **UNVERIFIED**. No S2 VDS performance result or S3/S4 Testnet order-semantics result is claimed by this overlay.
