# Source provenance and verification record

## Source material

- User-supplied source: `Вставленный текст(3).txt` (the v0.2.0 hardening proposal, code blocks, tests, and integration patch notes).
- Upstream repository examined through its public `main` files on 2026-12-19: README, `pyproject.toml`, `clock.py`, `ports.py`, `process_tick.py`, `coordinator.py`, `mapping.py`, Binance `ws.py`/`rest.py`, `runner.py`, `config.py`, `startup_reconcile.py`, `errors.py`, `sqlite_repo.py`, `schema.sql`, and `domain/quantize.py`.
- External API contract cross-check: current Binance Spot REST documentation for request-weight/order limits, response headers, 429/418 behavior, and `Retry-After` units.

## What was actually executed for this archive

| Check | Result | Environment / boundary |
|---|---|---|
| Focused tests | **51 passed** | Python 3.13.5, pytest 9.0.2, SQLite 3.46.1; test-only `Fill` fixture; isolated new modules |
| Python bytecode compilation | **PASS** (`compileall -q src tests validation_fixture`) | Python 3.13.5 |
| Partial-index query-plan check | **PASS** for `status='UNKNOWN'` and parameterized `status=?` | SQLite 3.46.1; local isolated SQL fixture, not target checkout |
| Full upstream test suite | **NOT RUN** | Full upstream checkout was not present in the workspace |
| Ruff lint/format | **NOT RUN** | Tool unavailable in the workspace |
| mypy | **NOT RUN** | Tool unavailable in the workspace |
| pip-audit / resolved lockfile | **NOT RUN** | No generated lockfile is included |
| Python 3.12 CI | **NOT RUN** | Needs upstream checkout / CI |
| VDS storage benchmark | **NOT RUN** | No target VDS benchmark executed |
| Live Testnet S3/S4 order contract | **NOT RUN** | No external order-semantic claim is made |
| Full patch integration | **NOT APPLIED** | Archive supplies overlay modules and patch guide only |

The 51 passing tests and `compileall` are **L4 only for these isolated modules under the stated local environment**. They are not evidence that the integration patches compile or that the whole trading core passes.

## Upstream facts cross-checked

- The upstream package metadata currently specifies `requires-python = ">=3.12"`, and its declared dependencies do not explicitly list `yarl`, despite `rest.py` importing `yarl.URL`. The P7 direct-dependency recommendation is grounded in that mismatch.
- `BookTick` currently stores `received_at_ms` and its `age_ms()` is calculated from that wall-clock value. The process-tick freshness check uses `clock.now_ms()`.
- `EngineCoordinator.note_rate_limit()` and `refresh()` currently use `clock.now_ms()` for the 429 deadline.
- The current ClockPort has no `monotonic_ms()` method; the WebSocket adapter calls `parse_book_ticker()` with only the wall-clock timestamp.
- Current config parsing accepts exactly `bounds` and `params`; `AppConfig` does not yet expose `account_risk`. The proposed sample `account_risk` section would be rejected until config parsing is changed.
- Current `Runner.close()` closes REST and repository resources; a new lock must be released even when either close operation raises.
- Current REST adapter imports `yarl.URL` directly, handles 418/403/429 and 5xx, and does not have an explicit 451 classification.

## External API facts cross-checked

Binance Spot docs describe `REQUEST_WEIGHT`, `ORDERS`, and `RAW_REQUESTS` limits in `exchangeInfo`; `X-MBX-USED-WEIGHT-*` reports IP usage; `X-MBX-ORDER-COUNT-*` is returned on successful order responses and is associated with account order-count limits; `Retry-After` is given in seconds for 429/418 responses. An order-rate-limit 429 may have no `Retry-After` header. Consequently, the rate-budget implementation is deliberately described as a partial, conservative entry gate, not a complete server-side limiter. A local SQLite 3.46.1 check also confirmed the proposed partial index can be used with an equality-bound parameter (`status = ?`); the target checkout must run the same query-plan test on its bundled SQLite version.

## Evidence labels

- **L1** — deduction from the stated requirements or theory.
- **L2** — technology property plus identified mechanism.
- **L3** — current specification or source code checked.
- **L4** — measurement or test actually executed in this session.

No upstream integration, benchmark, or live API outcome should be upgraded to L4 without running it.
