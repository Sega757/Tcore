# Changelog

## v0.2.0-review — 2026-12-19

### Added
- Reviewed standalone modules for monotonic time, account-risk ledger, response rate-budget tracking, and POSIX single-instance locking.
- Focused tests for the modules (51 passed in the current isolated local run).
- Review findings, upstream patch guide, provenance/evidence record, security notes, and contributor instructions.

### Changed from the submitted draft
- Monotonic backwards readings now fail instead of being silently clamped.
- Request-weight and order-count counters both participate in the early-degrade gate and expire conservatively.
- `Retry-After` seconds are parsed using Decimal and rounded upward; the longest pause is retained.
- Lock acquisition creates the parent directory, enforces private lock-file mode, and cleans up descriptors on failure.
- Startup reservation reconciliation will not silently release OPEN reservations attached to CLOSED/DUST positions.
- Third-asset commission P&L requires an explicit `PnlFill` carrying per-fill execution-time quote valuation.
- Removed the proposed MIT license file/badge; retain upstream Apache-2.0 licensing.
- P3 account-risk integration is explicitly BLOCKED pending crash-safe settlement of all terminal paths.

### Not claimed
- No full upstream checkout integration.
- No full upstream test suite, Ruff, mypy, pip-audit, Python 3.12 CI, VDS benchmark, or live Testnet order-semantics run.
