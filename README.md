# tcore — headless spot trading core (Binance Spot **Testnet** only)

[![Python 3.12+](https://img.shields.io/badge/python-3.12%2B-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)
[![Mode: Spot Testnet / Paper](https://img.shields.io/badge/mode-Spot%20Testnet%20%2F%20Paper--Only-orange)](#scope)
[![Arithmetic: Decimal-Only](https://img.shields.io/badge/math-Decimal--only-2ea44f)](#invariants)
[![Storage: SQLite WAL](https://img.shields.io/badge/storage-SQLite%20WAL%20(fsync)-003B57?logo=sqlite&logoColor=white)](#invariants)
[![Status: hardening v0.2.2 integrated](https://img.shields.io/badge/status-hardening%20v0.2.2%20integrated-8A2BE2)](CHANGELOG.md)

A single-process Python 3.12 / asyncio trading core built for correctness under failure:
every order has a write-ahead intent fsync'd before it is sent, the exchange is the source of
truth, every boot runs a fail-closed reconcile, and any unexplained state stops trading
(`HALTED_NEEDS_RECONCILE`) instead of guessing. Paper/testnet only: the config refuses any base
URL other than `https://testnet.binance.vision`.

> Not financial software and not a strategy: the bundled breakout signal exists only to drive
> the system end to end.

---

## 0. Scope

- Execution, order lifecycle FSM, crash recovery, and immutable risk envelopes only.
- Signal generation is decoupled behind `SignalSourcePort`; the bundled breakout signal is a driver, not advice.
- Any invariant violation, hash mismatch, or unverified exchange divergence halts the engine fail-closed until resolved via the operator CLI.

## 1. Architecture

```
presentation   cli.py (argparse) · runner.py (wiring, loops, shutdown) · operator.py (report/resolve)
               benchmark.py (spike S2) · smoke.py (spikes S3/S4) · settings.py
application    StartupReconcile · ProcessTick · ProtectionService · EmergencyClose · EngineCoordinator
               AccountRiskGate · RiskSettlementService · BreakoutSignalSource · ports (ExchangePort,
               StateRepositoryPort, ClockPort, AlertPort, ParamGatePort, SignalSourcePort, RateBudgetPort)
domain         frozen Position + state_hash · FSM · deterministic ids · quantize · pricing · reconcile
               timing (monotonic helpers) — pure, no I/O, Decimal only
infrastructure SQLite WAL repo (single writer thread, synchronous=FULL) · Binance REST (HMAC) / WS
               bookTicker · rate-limit budget · account-risk ledger · single-instance lock ·
               Pydantic config + bounds · logging alert sink · system clock (wall + monotonic)
sim            stateful in-process Binance simulator (real HTTP/WS on localhost) for tests/benchmarks
```

Dependencies point inward only. The domain never imports I/O; the application only knows ports.

### Position lifecycle

```
PENDING_BUY ──IOC fill──▶ FILLED ──OCO intent──▶ PROTECTING ──ack──▶ PROTECTED_SL_TP ──TP/SL──▶ CLOSED
     │ 0 fill / not found         (net < minQty/minNotional ▶ DUST)   │ OCO rejected
     ▼                                                                 ▼
 ABANDONED                                              EMERGENCY_EXIT ──market sell──▶ CLOSED
                                                               │ 3 attempts fail / unresolvable
                                                               ▼
                         OCO gone, not filled ─────────▶ RECONCILE_MISMATCH ──operator──▶ CLOSED | ABANDONED | PROTECTING
```

### Invariants the code enforces

| Invariant | Where |
|---|---|
| `clientOrderId = "tcr_" + uuid5(...).hex` (36 chars), derived from strategy/symbol/signal/leg/attempt | `domain/ids.py` |
| Entry: `PENDING_BUY` + ENTRY INTENT + the passed decision audit row + the **OPEN risk reservation** commit in **one** transaction (one fsync) before the POST | `ProcessTickUseCase`, `insert_position_with_intent` |
| Terminal close: FSM step + realized-P&L settlement (or reservation release) in **one** transaction; a close without its ledger write is impossible | `update_position_with_settlement`, `update_position_with_release` |
| Tick freshness is compared in the **monotonic** domain; a wall-clock step cannot fake or erase staleness; 429 pauses use the same domain | `domain/timing.py`, `BookTick.received_monotonic_ms`, `coordinator.note_rate_limit` |
| One trading process per database: a POSIX flock sidecar (`<db>.lock`, mode 0600, PID written only after the lock is held, file never unlinked); `:memory:` DBs skip it | `infrastructure/single_instance.py` |
| Every FSM step re-seals `state_hash = sha256(9 fields)`; a mismatch on read halts | `domain/model.py`, `sqlite_repo.py` |
| Unknown outcome (timeout/5xx) is never blindly retried: query by cid first; `/myTrades` loads fills | `orders.resolve_order`, `load_fills` |
| Emergency sell `attempt` advances **only** on a definitive non-execution; unresolvable → `RECONCILE_MISMATCH` + HALT | `emergency_close.py` |
| OCO attempts 0..2 (0 = original, 1..2 = operator re-protect): a list id is never reused | `ids`, `reconcile.py`, `operator.py` |
| New entries blocked while any journal row is `UNKNOWN`, during 429 `Retry-After`, while the observed rate budget is over threshold, on stale ticks, on WS loss, on shutdown | `EngineCoordinator`, `RateLimitBudget` |
| Optimistic lock on every position update (`WHERE version = ?`) | `sqlite_repo.py` |
| `order_journal(status)` and `decision_audit_log(ts_ms)` are fully indexed: the `UNKNOWN_ORDERS` gate uses a bound parameter and must never scan the journal | `schema.sql`, `tests/infrastructure/test_schema_indexes.py` |

### Account-level risk gate (TCORE-AUD-1.1)

Every entry passes a second gate before the exchange is touched. The decision and the durable
reservation share one SQLite transaction with the ENTRY intent:

- `max_open_positions` — count of OPEN reservations;
- `max_account_exposure_quote` — sum of OPEN reservations per quote asset;
- `max_daily_loss_quote` — realized P&L of settled positions since UTC midnight.

The reservation is released atomically when the position is ABANDONED or DUST, and settled with
the realized quote P&L atomically on every close path (OCO fill, emergency market sell). P&L is
computed from real `/myTrades` fills of the entry and exit orders; a commission in a third asset
(e.g. BNB) without an execution-time quote valuation halts with `RISK_SETTLEMENT_UNPRICED` and
leaves the reservation OPEN for operator review — daily P&L is never booked incomplete.

`config/params.example.json` carries the required block (envelopes: exposure 10–10000, daily loss
5–2000, positions 1–50):

```json
"account_risk": {"max_account_exposure_quote": "200", "max_daily_loss_quote": "50", "max_open_positions": 5}
```

`AccountRiskGate.snapshot(quote_asset, now_wall_ms)` returns a read-only `RiskSnapshot` (today's P&L,
open exposure, open positions, headroom, breach flags, `as_json()`) for monitoring dashboards.

### Proactive rate budget (TCORE-AUD-1.2)

At startup the runner reads `exchangeInfo.rateLimits` (fail-closed when missing) and builds a
`RateLimitBudget`. Every REST response feeds the observed `X-MBX-USED-WEIGHT-*` / `X-MBX-ORDER-COUNT-*`
counters into it; the coordinator degrades entries BEFORE a 429 when either counter crosses the
threshold (default 0.8) or a `Retry-After` pause is active. All budget timing is monotonic.

### Runtime states (in memory)

`STARTING → RECONCILING → RUNNING ↔ DEGRADED_NO_ENTRIES → HALTED_NEEDS_RECONCILE`

Degrade reasons: `UNKNOWN_ORDERS`, `RATE_LIMIT` (429 pause or observed budget), `STALE:<SYM>`,
`FEED:<SYM>`, `SHUTDOWN`. `HALTED_NEEDS_RECONCILE` is terminal for the process: the runner stops
and exits with code 4; protective OCOs stay on the exchange.

---

## 2. Install

```bash
python3.12 -m venv .venv && . .venv/bin/activate
pip install -e '.[dev]'
pytest                       # 476 tests, ~9 s, no network (localhost only)
ruff check src tests && ruff format --check src tests && mypy
```

Runtime dependencies: `aiohttp`, `pydantic` (v2), `yarl` (explicit; TCORE-AUD-1.10). Everything else is stdlib.

## 3. Configuration

Secrets and paths come from the environment (or `--env-file`; real environment variables win):

| Variable | Meaning |
|---|---|
| `BINANCE_API_KEY`, `BINANCE_API_SECRET` | **testnet** keys (16–128 alphanumerics) |
| `BINANCE_BASE_URL` | must be `https://testnet.binance.vision` (WS: `wss://stream.testnet.binance.vision`) |
| `TCORE_DB_PATH` | SQLite file (WAL; keep it on a local disk, not NFS) |
| `TCORE_STRATEGY_ID` | `[A-Za-z0-9_-]{1,64}`, part of every client order id |
| `TCORE_SYMBOLS` | e.g. `BTCUSDT` or `BTCUSDT,ETHUSDT` |
| `TCORE_RESERVED_BALANCES` | optional `BTC=1.0,ETH=0.5`: holdings that are **not** the strategy's. Testnet accounts come pre-funded; without a reserve the startup reconcile sees that balance as a `GHOST_POSITION` and halts. |

`config/params.example.json` holds `bounds` (operator ranges) and `params` (values inside them).
Both are additionally clamped by hard envelopes in code:

| Field | Hard envelope |
|---|---|
| `max_order_notional` | 5 – 1000 USDT |
| `stop_loss_pct` | 0.1 – 10 % |
| `take_profit_pct` | 0.1 – 20 % |
| `max_slippage_bps` | 1 – 100 bps (also the stop-limit offset below the stop) |
| `max_tick_age_ms` | 100 – 5000 ms |

JSON numbers are parsed as `Decimal`; floats never enter the system.

## 4. CLI

```bash
cp .env.example .env   # fill testnet keys
tcore run            --config config/params.example.json --env-file .env
tcore reconcile      --config config/params.example.json --env-file .env --show
tcore reconcile      --config config/params.example.json --env-file .env --resolve <position_id> --action CLOSE|PROTECT|ABANDON [--force]
tcore benchmark-s2   --iterations 500 --db-path /path/on/target/disk/s2.sqlite [--json]
tcore smoke-testnet  --config config/params.example.json --env-file .env [--symbol BTCUSDT] [--verify-orders]
```

| Exit code | Meaning |
|---|---|
| 0 | OK (clean shutdown, report RUN, smoke PASS) |
| 1 | usage error or operator request refused |
| 2 | configuration invalid |
| 3 | halted at startup: reconcile verdict HALT, trading never started |
| 4 | halted at runtime |
| 5 | startup failed (exchange unreachable, storage error) |

`run`: SQLite (pragmas verified) → single-instance lock → REST + time sync → `exchangeInfo` filters
+ rate limits → risk-ledger reconcile → **startup reconcile** → only then WS `bookTicker` (one
connection per symbol) and the protected-position sync loop (`sync_interval_ms`, default 2000).
WS stall/close → `DEGRADED_NO_ENTRIES`, reconnect with exponential backoff + jitter (500 ms … 30 s),
REST time resync, back to `RUNNING` after the first fresh tick. `SIGINT`/`SIGTERM`: entries are
blocked at once, the step in flight finishes (a tick handler is never cancelled mid-request), every
per-symbol lock is awaited, then WS, HTTP session, SQLite and the instance lock close.

`reconcile --show` is a dry run (no writes): DB vs exchange per symbol, the verdict the startup
reconcile would reach, `UNKNOWN` journal rows and the latest `decision_audit_log` entries. Exit 3 if
trading would not start.

`reconcile --resolve` only accepts `RECONCILE_MISMATCH` positions whose `state_hash` verifies, and
always writes an `OPERATOR` audit row (`guardrails_passed=1`, with the evidence it checked):
- `CLOSE` — the position is flat (sold by hand / by the exchange). Refused unless the exchange shows
  no own open orders and a dust base balance above the reserve (`--force` overrides, and is audited).
- `ABANDON` — nothing was ever bought. Same checks as `CLOSE`.
- `PROTECT` — re-arm protection for the base balance actually held: stop/take from the current
  price and params, `PROTECTING` + a fresh OCO intent (next attempt id) committed atomically, OCO
  submitted. If the exchange rejects it, the emergency exit runs.

## 5. Spikes

### S2 — fsync and hot-path latency (`benchmark-s2`)
Real SQLite on the given path (`WAL`, `synchronous=FULL`), real REST adapter against the in-process
simulator, real `ProcessTickUseCase`. Reports nearest-rank p50/p95/p99/max and a histogram for
(a) one `update_position_with_intent` commit and (b) tick → freshness → ParamGate → gates → entry
commit → the moment the IOC request is issued (network excluded). **Run it on the VDS disk**:

```bash
tcore benchmark-s2 --iterations 2000 --db-path /var/lib/tcore/s2-$(date +%s).sqlite
```

Accept if (b) p99 ≤ 20 ms. Container measurement of the current tree (3 × 500
iterations, ext4 on virtio, 2 vCPU, Python 3.12.16, SQLite 3.54.1): (a) p50 0.109–0.111 /
p95 0.131–0.144 / p99 0.220–0.315 ms; (b) p50 0.839–0.863 / p95 0.971–1.056 /
p99 1.153–2.210 / max ≤ 14.4 ms — gate (b) p99 ≤ 20 ms passes with margin. The hot path now
includes the account-risk admission gate and its release.
A virtualised disk may acknowledge flushes from a host cache, so the VDS run is what closes S2.

### S3 / S4 — order semantics on the real testnet (`smoke-testnet --verify-orders`)
Read-only checks first (`/time`, `/exchangeInfo`, `/ticker/price`, 3 WS ticks). With
`--verify-orders` it places and cancels minimal testnet orders:
- **S3**: resting GTC buy far below market; the same `newClientOrderId` again while open must be
  rejected; after cancel, reuse is attempted and the observed behaviour is reported.
- **S4**: buys a minimal lot by IOC if needed, places the OCO with `aboveType=LIMIT_MAKER` /
  `belowType=STOP_LOSS_LIMIT`, verifies both legs are open, cancels the list, sells the lot back.
All smoke orders are cancelled in `finally`. Smoke orders carry the tcore prefix: if cleanup ever
fails, `tcore run` will halt on `ORPHAN_ORDER` until they are cancelled on the exchange.
The logic is verified offline against the simulator; only a live run closes S3/S4.

## 6. Runbook (what to do for each HALT code)

Always start with `tcore reconcile --show`. Positions keep their OCO protection on the exchange
while the process is down. Never edit `positions_state` by hand: a changed row fails `state_hash`.

| HALT / alert code | Meaning | Action |
|---|---|---|
| `STATE_CORRUPTION` | a stored position fails `state_hash` | Stop. Restore the DB from backup or inspect the row; trading cannot resume on a corrupted row. Compare with the exchange (orders, balance) before anything else. |
| `ORPHAN_ORDER` | tcore-prefixed order open on the exchange that no active position expects (e.g. leftover smoke order) | Cancel it on the testnet UI/API, then `run`. |
| `GHOST_POSITION` | base balance above dust with no active position | Either set `TCORE_RESERVED_BALANCES` (holdings are not ours) or sell the balance, then `run`. |
| `PROTECTION_MISSING` | position protected in DB, OCO gone, balance still there | Position moves to `RECONCILE_MISMATCH`. Check the exchange: if you want protection back, `--resolve <id> --action PROTECT`; if you sold by hand, `--action CLOSE`. |
| `REQUIRES_OPERATOR` | state the classifier will not guess about (e.g. `FILLED` with OCO open, or `RECONCILE_MISMATCH`) | Read the reason in `--show`; for `RECONCILE_MISMATCH` use `--resolve`. |
| `EMERGENCY_EXIT_FAILED` | 3 market sells failed or an outcome stayed unknown | Position is `RECONCILE_MISMATCH`. Sell manually on the exchange, then `--action CLOSE`. |
| `ENTRY_UNRESOLVED` | entry IOC still open / not found while a decision was required | `--show`; usually resolves on the next `run` (reconcile re-queries by cid). If the order is truly open, cancel it first. |
| `PROTECTION_UNRESOLVED` | OCO outcome unknown twice | Restart: reconcile acknowledges an open OCO or resubmits with the same ids. |
| `INTERMEDIATE_STATE_AFTER_ERROR` | an error interrupted an entry/protection/emergency step | Restart: the startup reconcile finishes the step from the journal. |
| `EXCHANGE_BAN` | HTTP 418 or 403 (WAF) | Wait out the ban (`Retry-After`), check request rates / IP, then `run`. |
| `EXCHANGE_AUTH` | invalid key, IP whitelist, permissions | Fix keys (Spot trading enabled, IP allowed), then `run`. |
| `EXCHANGE_GEOBLOCKED` | HTTP 451 (Unavailable For Legal Reasons): the endpoint refuses this region | Persistent: move the deployment to an allowed region/endpoint. Do not retry from the same host. |
| `EXCHANGE_PROTOCOL` | response did not match the API contract | Possible API change: do not resume; capture logs, update the adapter, re-run `smoke-testnet`. |
| `CLOCK_DRIFT` | time resync failed (RTT/offset beyond limits) | Check NTP (`chronyc tracking`), network latency to the venue; then `run`. |
| `RECONCILE_FAILED_EXCHANGE` / `RECONCILE_FAILED_STORAGE` / `RECONCILE_FAILED_DOMAIN` | reconcile could not complete: exchange failure / storage failure / domain invariant | Fix connectivity, storage or capture the invariant, then `run`. |
| `RECONCILE_INVARIANT`, `UNCONFIGURED_SYMBOL` | reconcile logic gap / active position on a symbol not in `TCORE_SYMBOLS` | Fix `TCORE_SYMBOLS` or capture logs, then `run`. |
| `RISK_LEDGER` | a terminal position still has an OPEN risk reservation (settlement crashed in an older build) | Compare the position and the ledger after verifying fills. There is no dedicated CLI command yet (Track 5): settlement/release is done from a Python console via `SqliteAccountRiskLedger.settle()/release()` for the position id, then `run`. |
| `RISK_SETTLEMENT_UNAVAILABLE` | exit fills could not be fetched (no exit order id / exchange did not serve `/myTrades`) | Position is CLOSED, reservation stays OPEN. Verify fills on the exchange, settle from a Python console via `SqliteAccountRiskLedger.settle()` (no CLI command yet), then `run`. |
| `RISK_SETTLEMENT_UNPRICED` | a commission in a third asset (e.g. BNB) has no execution-time quote valuation | Position is CLOSED and protected by the exchange; the reservation stays OPEN. Value the fee manually and settle the same way (no CLI command yet), then `run`. |
| `STORAGE_FAILURE`, `UNEXPECTED_ERROR`, `STARTUP_FAILED` | storage error or a bug | Keep logs and the DB; investigate before restarting. |
| `DUST_POSITION`, `DUST_RESIDUAL`, `RATE_LIMITED`, `EMERGENCY_REJECTED` | warnings, not halts | No action required; recurring `RATE_LIMITED` means lowering request rate. |

Deploy as a systemd service with `Restart=no` (a halt must not auto-restart into a loop) and
`KillSignal=SIGTERM`, `TimeoutStopSec=45` (longer than `shutdown_grace_s`).

## 7. Open items (UNVERIFIED)
- **S2** on the VDS disk (container numbers above are L4 for the container only).
- **S3** `newClientOrderId` reuse after a final status on the real testnet.
- **S4** live OCO parameter names, WS endpoint, `/ticker/price`, `Retry-After` units.
- `PARTIALLY_FILLED` finality and partial OCO-leg fill semantics: kept out of changes until verified
  live (blind edits here risk false HALTs) — R&D Track 1.
- `exchangeInfo` filters and rateLimits are loaded **once at startup**; there is no runtime refresh
  yet (long-running processes can miss filter updates) — R&D Track 1.
- Testnet accounts being pre-funded (motivates `TCORE_RESERVED_BALANCES`): from memory, confirm on first `--show`.
- Hard envelopes (params and account-risk) are developer assumptions, not exchange-derived limits.
- Third-asset commission valuation (BNB discount): the ledger fails closed (`RISK_SETTLEMENT_UNPRICED`)
  until a live fee-policy decision (R&D Track 1).
