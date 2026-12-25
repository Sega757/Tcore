# Changelog

All notable changes to tcore are documented here. Format follows Keep a Changelog;
versions are the working-tree revisions discussed in the audit TODOs.

## [0.2.2] — 2026-12-25 — point-audit pass (GitHub HEAD `4fa4281`)

Targeted audit of `src/tcore/application/` and doc consistency on top of 0.2.1. FSM, Decimal
arithmetic, write-ahead intents, WAL schema and the `FINAL_STATUSES` set (including
`PARTIALLY_FILLED`) untouched; partial-OCO semantics remain UNVERIFIED (R&D Track 1).

### Fixed
- **Risk-ledger atomicity on the reconcile paths (TCORE-AUD-1.1)**: `StartupReconcileUseCase`
  now takes the `RiskSettlementService`; `ABANDON_ENTRY` and `ADOPT_ENTRY_RESULT -> ABANDONED/DUST`
  release the reservation in the SAME transaction (`update_position_with_release`); `MARK_CLOSED`
  settles realized P&L atomically (`update_position_with_settlement`) after resolving the real
  exit order ids (EMERGENCY journal rows with `executed_qty > 0`, else the FILLED OCO leg via
  `query_order`, journaled onto the list row). No exit fills -> position still closes, halt
  fail-closed (`RISK_SETTLEMENT_UNAVAILABLE`), reservation stays OPEN for review.
- **Audit reject codes (degrade reasons)**: `normalize_reject_code` maps every runtime reason to
  `^[A-Z][A-Z0-9_]{1,63}$` (`STALE:<SYM>` -> `STALE_TICK`, `FEED:<SYM>` -> `FEED_UNAVAILABLE`,
  sanitized fallback). A signal arriving during a WS outage no longer produces
  `InvariantViolationError` -> `UNEXPECTED_ERROR` halt.
- **Reconcile halt codes (TCORE-AUD-1.8)**: `handle_error()` no longer races the specific verdict
  (`halt()` is first-wins). `StorageError` -> `RECONCILE_FAILED_STORAGE`, plain `DomainError` ->
  `RECONCILE_FAILED_DOMAIN` directly; `StateIntegrityError` keeps `STATE_CORRUPTION`; halting
  exchange codes (`EXCHANGE_AUTH/BAN/GEOBLOCKED/PROTOCOL`) keep priority; non-halting exchange
  errors warn then `RECONCILE_FAILED_EXCHANGE`.
- **Emergency close settlement inputs**: exit ids are collected only from EMERGENCY rows with
  `executed_qty > 0` (deduplicated) — canceled/expired attempts no longer cause a false
  `RISK_SETTLEMENT_UNAVAILABLE`. Executed quantity is tracked per attempt and a resolved result
  (exchange-cumulative) REPLACES the journaled value — a stuck UNKNOWN/ACKED row can no longer
  double-count into `sold`.
- **Unknown OCO outcome (protection)**: both legs are checked (TP then SL); a leg already
  `FILLED/CANCELED/EXPIRED/REJECTED` is never silently ACKed into `PROTECTED_SL_TP` — the runtime
  halts `PROTECTION_UNRESOLVED` and the startup reconcile reclassifies with a fresh snapshot.
  `PARTIALLY_FILLED` deliberately keeps the previous behavior (UNVERIFIED, Track 1).
- **Single wall-clock reading per transaction** in `ProcessTickUseCase._entry`,
  `RiskSettlementService.close_with_settlement` and the new reconcile branches (UTC-midnight skew
  cannot split a position row from its reservation timestamp).

### Docs
- `realized_pnl_quote` docstring aligned with `PnlFill` (`commission_quote_value` is the FULL
  commission value, not a unit rate); `ports.py` module docstring de-sliced; version aligned at
  `0.2.2` (pyproject + badge); `SECURITY.md` states dependency ranges honestly instead of "pinned";
  removed dangling `ADR-0` references; README runbook: added `RISK_SETTLEMENT_UNAVAILABLE`, honest
  operator-settlement wording (no CLI command yet — Track 5), `snapshot(quote_asset, now_wall_ms)`
  signature; benchmark numbers re-synced across README/CHANGELOG/REPORT (container, 3 × 500
  iterations on the final tree: fsync p50 0.109–0.111 / p99 0.220–0.315 ms, hot path
  p50 0.839–0.863 / p99 1.153–2.210 ms — gate (b) p99 ≤ 20 ms passes with margin).

## [0.2.1] — 2026-12-24 — audit implementation pass (09efbab base, 978c6bc9 reference)

Implemented against `TODO_tcore-systems-audit.md`. Nothing was claimed without a test; the
PARTIALLY_FILLED / partial-OCO semantics remain UNVERIFIED and untouched (live testnet work,
R&D Track 1).

### Added
- **AccountRiskGate (TCORE-AUD-1.1, Critical)**: account-level exposure cap, daily-loss cap and
  open-position cap. The risk reservation commits in the SAME SQLite transaction as
  `PENDING_BUY + ENTRY INTENT` (`insert_position_with_intent(..., risk=...)`); realized daily P&L
  settles atomically on every terminal close path (OCO fill, emergency sell) via
  `update_position_with_settlement`; ABANDONED/DUST release atomically via
  `update_position_with_release`. New `account_risk_reservation` table + indexes in `schema.sql`.
  Third-asset commissions without a quote valuation halt with `RISK_SETTLEMENT_UNPRICED` and leave
  the reservation OPEN (fail-closed, never book incomplete P&L). Read-only `RiskSnapshot`
  (`AccountRiskGate.snapshot`) prepared for a monitoring panel. Required `account_risk` block in
  `params.json` with hard envelopes.
- **RiskSettlementService**: realized quote P&L from real entry/exit fills (`/myTrades` contract),
  wired into `sync_protected` close and `EmergencyCloseUseCase`.
- **Single-instance lock (TCORE-AUD-1.7)**: POSIX flock sidecar `<db>.lock` (O_CREAT|O_RDWR before
  locking, mode 0600, PID written only after the lock is held, file never unlinked); Windows falls
  back to `msvcrt.locking`; `:memory:` databases skip the file lock. Wired into `Runner.open/close`.
- **Proactive rate budget (TCORE-AUD-1.2)**: `exchangeInfo.rateLimits` -> `RateLimitBudget`
  (weight + order counters separately, conservative expiry, monotonic deadlines). REST responses
  feed observed `X-MBX-USED-*` headers; the coordinator degrades entries before a 429. Fail-closed
  at startup when the exchange does not publish limits.
- **HTTP 451 -> `ExchangeGeoBlockedError` (TCORE-AUD-1.6)**: halts; runbook entry `EXCHANGE_GEOBLOCKED`.
- **RECONCILE_FAILED split (TCORE-AUD-1.8)** into `RECONCILE_FAILED_EXCHANGE` / `_STORAGE` / `_DOMAIN`.
- **SQLite indexes (TCORE-AUD-1.13/1.9)**: full `order_journal(status)` (a partial index cannot
  serve the parameterized UNKNOWN_ORDERS gate — proven by `EXPLAIN QUERY PLAN` tests with a bound
  parameter) and `decision_audit_log(ts_ms)`.
- **Monotonic clock domain (TCORE-AUD-1.12)**: `ClockPort.monotonic_ms()`; `BookTick.received_monotonic_ms`
  stamped at socket parse; freshness via `domain/timing.is_stale`; 429 pause deadlines in
  `coordinator.note_rate_limit` moved off wall-clock; wall-clock steps cannot fake tick age.

### Changed
- `pyproject.toml`: `yarl` is an explicit dependency (TCORE-AUD-1.10).
- `EngineCoordinator.refresh()` merges Retry-After pauses and observed budget into one RATE_LIMIT reason.
- Test harness (`tests/application/fakes.py`): dual-domain fake clock, default fills mirroring the
  real `/myTrades` contract, risk gate + settlement wiring.
- Simulator `exchangeInfo` publishes `rateLimits`; the e2e fake Binance server does the same.

### Removed (overlay 0.2.0 cleanup)
- `validation_fixture/`, `docs/hardening/`, `MANIFEST.sha256`, `SOURCE_AND_VERIFICATION.md`,
  `LICENSE_NOTICE.md`; restored the upstream README and `__init__` docstrings.
- `CONTRIBUTING.md` / `SECURITY.md` / this changelog rewritten for the standalone project (the
  previous versions described the overlay, not the repository).

### Verification
- `pytest` 457 passed (was 438 before this pass), `ruff check` clean, `ruff format --check` clean,
  `mypy --strict` clean (45 source files), `benchmark-s2` clean on this host: fsync p50 0.110 ms /
  p99 0.24 ms, hot path p50 0.766 ms (now including the risk-gate admission and release).

### Not claimed
- No live Testnet S3/S4 order-semantics runs (no network access from the working environment).
- PARTIALLY_FILLED in FINAL_STATUSES and partial-OCO behavior remain UNVERIFIED by design.
- No User Data Stream, filter refresh at runtime, or Watchdog process (R&D Tracks 1-3).

## [0.2.0] — 2026-12-19

Overlay submission (`09efbab`): standalone modules for monotonic time, account-risk ledger,
rate budget and single-instance locking with focused tests, plus review artifacts. Not integrated
into the runtime; superseded by 0.2.1.
