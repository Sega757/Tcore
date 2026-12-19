# Security policy — hardening overlay

This overlay is intended only for the existing project’s documented **Testnet/paper-only** boundary. It does not authorise mainnet use, real-money operation, or removal of the upstream base-URL allowlist.

## Reporting

For vulnerabilities in the upstream project, follow the upstream repository’s current private reporting process. Do not publish credentials, API keys, secrets, account identifiers, database files, or unredacted logs in an issue.

## Threats addressed by this overlay

- Wall-clock steps masking elapsed tick age or rate-limit pauses.
- Duplicate process instances sharing one SQLite database.
- Unobserved request-weight or order-count pressure.
- Account-risk reservations left behind or incorrectly released during crashes.
- Missing execution-time commission valuation in quote-currency P&L.
- Misclassification of exchange restriction responses and startup reconcile failures.

## Residual risks

- Account-risk integration is blocked until all close paths settle exactly once and recover across crash windows.
- Rate budgeting is advisory and partial; it does not model every exchange limit or activity outside this process.
- `flock` is POSIX/local-host coordination, not a distributed lock.
- Venue order semantics that require contract verification remain unverified and unchanged.
- No full upstream integration, VDS benchmark, or Testnet smoke run was performed for this archive.

## Required safeguards

Preserve the upstream Testnet-only endpoint restriction. Never put credentials in source, fixtures, logs, or this archive. Keep local DB/WAL/lock files private to the service account. Avoid running two processes against the same DB. Treat any unknown exchange result or unreconciled position state as unresolved; do not blind-retry a mutating request.
