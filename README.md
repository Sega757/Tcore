# tcore — hardening overlay v0.2.0 (reviewed)

[![Python](https://img.shields.io/badge/python-%3E%3D3.12-blue)](https://www.python.org/)
![Scope](https://img.shields.io/badge/scope-testnet%20%2F%20paper%20only-red)
![Status](https://img.shields.io/badge/integration-manual%20%2F%20unverified-orange)

This archive is a **reviewed hardening add-on for** [`Sega757/tcore`](https://github.com/Sega757/tcore). It is **not a replacement for the upstream repository and does not contain its complete existing source tree**. It includes five self-contained hardening modules, focused tests, and a manual integration patch guide for the current upstream layout.

The upstream project currently describes itself as a Binance Spot Testnet-only core and its package metadata requires Python `>=3.12`. Preserve the upstream testnet-only restriction and its existing license when applying this overlay. Do not use this bundle to enable real-money trading or to bypass the configured testnet boundary.

## What changed in this review

The submitted v0.2.0 draft was not accepted verbatim. The review found and corrected these issues in the new modules:

1. **Monotonic time reversal:** the original helper clamped a backwards timestamp difference to zero. This could conceal a wrong clock domain. The revised helper raises `ValueError`.
2. **Rate-limit accounting:** order-count headers were parsed but not included in the gate; observations could remain stale; a shorter subsequent 429 pause could shorten a previous pause; `Retry-After` parsing used binary float. The revised module handles weight and order counters separately, expires them conservatively, preserves the longest pause, parses seconds with `Decimal`, and rounds milliseconds upward.
3. **Single-instance lock:** the original lock could fail when the DB parent directory did not exist and did not enforce permissions on an existing file. The revised POSIX lock creates the parent directory, applies mode `0600`, rejects symlink-following where supported, and cleans up its descriptor on acquisition failures.
4. **Account-risk startup recovery:** the original approach could release a reservation for a `CLOSED` position after a crash-before-settlement, erasing daily-loss history. The revised reconciliation only releases a reservation with no position row or an `ABANDONED` row; an open reservation attached to `CLOSED` or `DUST` stops for operator review.
5. **Commission valuation:** a single BNB→quote rate for all fills is not necessarily an execution-time valuation. The revised P&L helper requires an explicit `PnlFill` wrapper carrying the quote value of each individual third-asset commission and fails closed if one is missing.

The review also found integration defects in the original patch instructions. They are documented below; the integration changes are not claimed as applied.

## Contents

```text
.
├── README.md
├── CHANGELOG.md
├── CONTRIBUTING.md
├── SECURITY.md
├── LICENSE_NOTICE.md
├── SOURCE_AND_VERIFICATION.md
├── docs/
│   └── hardening/
│       ├── PATCHES.md
│       └── REVIEW_FINDINGS.md
├── src/tcore/
│   ├── domain/timing.py
│   ├── application/account_risk.py
│   └── infrastructure/
│       ├── account_risk_repo.py
│       ├── rate_limit.py
│       └── single_instance.py
├── tests/
│   ├── domain/test_timing.py
│   ├── application/test_account_risk_gate.py
│   └── infrastructure/
│       ├── test_rate_limit.py
│       └── test_single_instance.py
├── validation_fixture/
│   └── tcore/domain/quantize.py
└── .github/workflows/hardening-overlay.yml
```

`validation_fixture/` is **test-only**. It mirrors the public constructor contract of the upstream `Fill` dataclass so the isolated tests can execute without copying or impersonating upstream project source. Do not add it to the production package. The included GitHub Actions workflow runs only this overlay's isolated checks; it does not replace the upstream test/quality workflow.

## Modules

| File | Responsibility | Integration state |
|---|---|---|
| `domain/timing.py` | Monotonic elapsed-time helpers and UTC-day boundary | Complete standalone module; P1 wiring required |
| `application/account_risk.py` | Quote-asset exposure, daily-loss and open-position gate; reservation lifecycle; fill P&L helper | Complete standalone module; P3 wiring **blocked** |
| `infrastructure/account_risk_repo.py` | SQLite ledger adapter with Decimal text storage and idempotent settlement | Complete standalone module; P3 wiring **blocked** |
| `infrastructure/rate_limit.py` | Weight/order counter parser, window guard, and monotonic pause accounting | Complete standalone module; P5 wiring required |
| `infrastructure/single_instance.py` | POSIX `flock` sidecar guard | Complete standalone module; P6 wiring required |

## Verification performed for this archive

- **51 focused tests passed** in this session using Python `3.13.5` and `pytest 9.0.2`.
- `compileall` is included as a separate syntax check in the verification record.
- Tests exercise isolated modules using the test-only `Fill` fixture. They do **not** prove integration with the full upstream repository.
- The full upstream suite, Python 3.12 CI, Ruff, mypy, dependency audit, VDS benchmark, and Testnet order-contract tests were **not run in this session**.
- This archive does not claim an L4 result for the entire project or that upstream integration is complete.

Run the isolated tests from this directory:

```bash
PYTHONPATH=validation_fixture:src python -m pytest -q
python -m compileall -q src tests validation_fixture
```

After applying any integration patch to a real checkout, run the upstream suite and its declared quality gates on Python 3.12:

```bash
python -m pytest
ruff check src tests
ruff format --check src tests
mypy
```

Those commands are a checklist, **not reported results**.

## Important limitations

- **Account-risk wiring remains blocked.** Reserving account exposure and writing the existing ENTRY intent currently occur in separate transactions. Startup recovery can release an orphan reservation, but every successful, failed, abandoned, and terminal path must be wired and crash-reconciled before daily-loss accounting can be called complete.
- **Daily P&L is per quote asset.** No cross-quote currency conversion is implemented. Third-asset commissions require execution-time quote valuations per fill. Partial-close accounting is out of scope.
- **Rate-limit tracking is conservative, not authoritative.** The module handles response `REQUEST_WEIGHT` and `ORDERS` counters. It does not implement a complete `RAW_REQUESTS` counter, shared-IP coordination, or all server-side reset semantics. The threshold (default 80%) is an operator-selected early-degrade guard, not an exchange guarantee.
- **P1/P2/P4/P5/P6/P7 require manual integration** and their complete repository-level tests.
- `PARTIALLY_FILLED`, OCO leg finality, and other live venue semantics remain unmodified pending independent contract verification. Do not infer them from the simulator or from this overlay.
- POSIX `flock` is a local process-coordination mechanism; it is not a distributed lock and must not be treated as safe coordination over arbitrary network filesystems.
- No mainnet support is included or authorized by this package. Keep the upstream Testnet-only configuration boundary intact.

## Integration order

1. Read [`docs/hardening/REVIEW_FINDINGS.md`](docs/hardening/REVIEW_FINDINGS.md).
2. Apply additive schema/index changes and the independent P1/P2/P4/P5/P6/P7 patches one vertical slice at a time.
3. Treat P3 as **BLOCKED** until the transaction/recovery design in [`PATCHES.md`](docs/hardening/PATCHES.md) is completed and tested; do not advertise the daily-loss limit as an enforced guard yet.
4. Run the full upstream checks on a clean checkout and update evidence status from actual results only.

## References

- [Upstream repository](https://github.com/Sega757/tcore)
- [Binance Spot REST API — general information and limits](https://developers.binance.com/en/docs/products/spot/rest-api)
- [Python `fcntl.flock`](https://docs.python.org/3/library/fcntl.html)
- [SQLite WAL](https://www.sqlite.org/wal.html)

See [`SOURCE_AND_VERIFICATION.md`](SOURCE_AND_VERIFICATION.md) for source provenance and evidence boundaries.
