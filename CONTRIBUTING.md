# Contributing to tcore

## Scope

This repository is the trading core itself, not an overlay. Changes land on `main` only after the
full local check suite passes:

```bash
python -m pytest          # full suite, no network (simulator on localhost only)
ruff check src tests
ruff format --check src tests
mypy                      # strict
tcore benchmark-s2 --iterations 500 --db-path /path/to/fresh/s2.sqlite   # when storage paths change
```

## Engineering rules

1. Money is Decimal-only. Floats, bools and non-finite values are rejected at every boundary.
2. Domain logic has no I/O and no ambient clock reads; time sources are injected.
3. Durations, freshness checks and pause deadlines use the monotonic clock domain; wall-clock time
   is reserved for epoch/calendar timestamps and exchange signatures.
4. Every order has a write-ahead intent fsync'd before the request; unknown outcomes are resolved
   by query, never by blind retry.
5. Risk reservations, settlements and releases share the transaction with the corresponding FSM
   transition - never a separate commit.
6. A patch may not claim integration until the full suite passes on the target checkout.
7. Fail-closed beats convenient: an unexplained state halts the runtime for operator review.

## Test layout

- `tests/domain` - pure FSM, ids, quantize, reconcile, timing.
- `tests/application` - use cases against real SQLite + fake exchange (`fakes.py` harness).
- `tests/infrastructure` - adapters: REST/WS mapping, storage, rate limit, single-instance lock.
- `tests/e2e`, `tests/presentation` - full runtime cycles against the in-process simulator.
