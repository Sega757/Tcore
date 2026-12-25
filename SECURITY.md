# Security policy

## Supported scope

Binance **Spot Testnet** only: the configuration layer refuses any other base URL. The system is
not intended to hold production funds in its current stage.

## Reporting

Do not open public issues for exploitable behavior. Contact the repository owner directly and
include: commit hash, reproduction steps, and (if possible) a failing test. Response target: 72 h.

## Hard rules enforced in code

- Secrets live in environment variables or `.env` files (0600 recommended); they are never logged
  and never persisted into SQLite, audit rows or order journals.
- API keys are validated against `^[A-Za-z0-9]{16,128}$` and sent only in the `X-MBX-APIKEY`
  header; request signatures are HMAC-SHA256 over the exact query string.
- The single-instance lock (`<db>.lock`, flock, mode 0600) prevents two trading processes from
  double-spending the same account; the lock file is never unlinked while held.
- `decision_audit_log` is append-only (SQL triggers abort UPDATE/DELETE).
- Dangerous operator commands (`reconcile --resolve --force`) write an OPERATOR audit row carrying
  the evidence they checked.
- Dependencies are declared as bounded ranges in `pyproject.toml` (no lock file yet): reproducible
  builds require a lock (Track 5). Run `pip-audit` before releases.

## Threat model notes

- A compromised host defeats all in-process guarantees; move the DB off shared/NFS volumes.
- The Control Plane (dashboard/Telegram/AI advisor) is not built yet: when it arrives it must be a
  separate process with read/suggest tokens, no direct DB writes, and no ability to modify hard
  envelopes or reserved balances (R&D Track 6).
