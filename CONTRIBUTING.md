# Contributing to the hardening overlay

## Scope

This directory is an overlay for `Sega757/tcore`, not a standalone replacement repository. Apply it to a clean checkout after reviewing the exact target commit. Do not copy the test-only `validation_fixture` into production `src`.

## Local isolated checks

```bash
PYTHONPATH=validation_fixture:src python -m pytest -q
python -m compileall -q src tests
```

## Upstream integration checks

Run these from the upstream checkout on Python 3.12 (the current project declares `>=3.12`):

```bash
python -m pytest
ruff check src tests
ruff format --check src tests
mypy
```

## Engineering rules

1. No patch may claim integration until the full upstream suite passes on the target checkout.
2. Money remains Decimal-only. Reject float/bool/non-finite values at boundaries.
3. Domain logic has no I/O or ambient clock reads; inject time sources.
4. Use monotonic time for durations, freshness, pause deadlines, and watchdogs. Use wall-clock time only for epoch/calendar timestamps and external API signatures.
5. Unknown mutating request outcomes are not safe to blindly retry. Preserve the upstream query/reconcile policy.
6. Account exposure reservation and daily P&L must recover from every crash window; do not advertise a daily-loss safeguard while any terminal path is unsettled.
7. Per-fill third-asset fees need execution-time quote valuation. Missing valuation is an error, not zero.
8. Rate counters for request weight (IP) and order count (account) must remain separate; early-degrade thresholds are project assumptions, not exchange guarantees.
9. Preserve upstream Testnet-only configuration and license metadata.
10. Keep S3/S4 venue semantics marked UNVERIFIED until dedicated contract tests provide evidence.

Every patch should name: failure risk, code mechanism, test, evidence level, and residual risk.
