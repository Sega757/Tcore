# Review findings — hardening proposal v0.2.0

Review date: 2026-12-19. Scope: user-supplied v0.2.0 proposal compared with public upstream `main`, plus independent review of the new module code included in this archive.

## Confirmed upstream mismatches

| Area | Current upstream observation | Review conclusion |
|---|---|---|
| Tick freshness | `BookTick` has only wall-clock `received_at_ms`; `ProcessTickUseCase._is_stale()` calls `clock.now_ms()` | P1 is justified; all constructors, parser callsites, fakes, and audit metadata must migrate together |
| 429 pause | `EngineCoordinator.note_rate_limit()` and `refresh()` use wall-clock `now_ms()` | P1 must also change the coordinator deadline, not just tick freshness |
| Clock port | No monotonic method exists in the current ClockPort | Add it to the port and every fake/test clock |
| Parser/WS | `parse_book_ticker()` takes one timestamp and WS supplies `now_ms()` only | Add an explicit monotonic receive timestamp; retain wall-clock timestamp for audit/display |
| Config | JSON root currently must equal `{"bounds", "params"}`; AppConfig has no `account_risk` field | P3's sample config is invalid until `config.py`, AppConfig, and RuntimeSettings are updated |
| REST 451 | `_handle_response()` explicitly handles 418, 403, 429, 5xx etc., but has no 451 branch | P4 should classify 451 separately and halt; never suggest geographic circumvention |
| Reconcile error classes | Current catch calls `coordinator.handle_error()` then always halts with `RECONCILE_FAILED` | The proposal's order of operations prevents its specialised codes from being reached for many exception types |
| Lock lifecycle | Runner opens the repository after construction and closes REST/repo in `close()` | P6 lock must handle a missing DB parent and release in a `finally` path on startup/close errors |
| Dependency | `rest.py` imports `yarl.URL`; `pyproject.toml` does not list `yarl` directly | P7 is justified; pin/lock the resolved dependency separately and audit it |
| License | Upstream project page identifies Apache-2.0 | Remove the proposed MIT `LICENSE` and MIT badge; preserve upstream licensing |
| Python version | Upstream `pyproject.toml` requires Python `>=3.12` | The proposed Python 3.10.9 test session cannot be treated as supported-version integration evidence |

## Defects corrected in the add-on modules

### `domain/timing.py`

The proposal clamped negative age to zero. That can conceal accidentally mixed clock domains or a broken injected clock. The reviewed helper rejects backwards monotonic readings.

### `infrastructure/rate_limit.py`

- The proposal parsed `X-MBX-ORDER-COUNT-*` but `should_degrade()` only considered request weight. The reviewed code includes both counters independently.
- Old counters had no expiry. The reviewed code retains a counter for a conservative full interval from its latest observation, then expires it. This can cause over-throttling but avoids assuming a reset occurred early.
- A new shorter 429 pause could overwrite a longer existing pause. The reviewed code keeps the maximum deadline.
- `Retry-After` used `float`. The reviewed parser uses `Decimal` and rounds up to whole milliseconds.
- Boolean values pass Python's `isinstance(x, int)` check. The reviewed exchangeInfo parser explicitly rejects booleans for numeric fields.
- A monotonic clock reversal is now an error, not a quiet counter reset.

### `infrastructure/single_instance.py`

- The reviewed lock creates the parent directory because Runner acquires it before repository initialization (where the upstream repository creates its DB directory).
- The reviewed lock enforces `0600` on an existing file as well as a newly created file.
- Descriptor/lock cleanup is performed if acquisition fails.
- The lock sidecar is never unlinked; unlinking a held file can allow a second process to lock a different inode.

### `application/account_risk.py` and `account_risk_repo.py`

- The earlier orphan-cleanup idea passed only active position IDs. That can release an OPEN risk reservation for a position already marked CLOSED, which can erase a daily loss after a crash between the close and settle transactions.
- The reviewed ledger reads **all** persisted position states. It releases a reservation only when there is no corresponding position row or the state is `ABANDONED`; `CLOSED`/`DUST` with OPEN reservations stop for operator review.
- A single cached fee rate for all BNB fills can misvalue fees across time. The reviewed P&L function requires each input to be a `PnlFill` carrying an execution-specific quote value for any third-asset commission; a missing value fails closed.
- Entry base-asset commission is assumed already reflected in the net quantity later exited; exit base-asset commission is valued at that fill's price. This accounting convention must match the calling code and fill provenance.

## Patch instruction defects that remain integration work

1. **P3 is not production-complete.** The proposed reserve and ENTRY intent writes are separate transactions (there is an extra fsync). This can be conservative with correct startup recovery, but it is not one atomic transaction. More importantly, only one close path settles P&L. Startup `MARK_CLOSED`, emergency close, operator CLOSE, dust handling, and any other terminal transition must be handled. The close transition and risk settlement must be atomic or replayable after a crash. Until then, `max_daily_loss_quote` is not a complete account-wide safeguard.
2. **P4 exception ordering is wrong in the draft.** Calling generic `handle_error()` first can already halt with `UNEXPECTED_ERROR`, `STATE_CORRUPTION`, `EXCHANGE_BAN`, or another code. Then `if not is_halted` skips the intended `RECONCILE_FAILED_*` code. Classification must occur first while preserving special fatal errors.
3. **P5 does not fully wire the budget.** The new budget must receive response headers with a monotonic observation time; the REST client's existing monotonic source can be injected. The 429 flow should update both the coordinator's entry pause and the budget's pause deadline. REST's old integer-only `Retry-After` parser should be replaced or delegated to the Decimal parser. `ORDERS` and `REQUEST_WEIGHT` are different server limits; do not add their counters together.
4. **P6 release must be exception-safe.** Releasing the lock only after a successful repository close is insufficient. Use a `finally` block. A `flock` sidecar is POSIX/local-process coordination, not a distributed lock.
5. **P2 is additive.** The upstream startup applies the schema script. Add `CREATE INDEX IF NOT EXISTS` statements; do not bump `SCHEMA_VERSION` unless a corresponding migration/versioning rule is added.
6. **P7 needs a real resolved lockfile.** Listing `yarl` as a direct dependency is correct; saying a lockfile is included or that `pip-audit` passed is not correct until it is actually generated and audited.

## Deliberately not changed

The proposal correctly leaves live order semantics such as `PARTIALLY_FILLED` finality and partial-OCO recovery as UNVERIFIED pending dedicated venue-contract evidence. This archive does not alter those state transitions or claim to resolve them.
