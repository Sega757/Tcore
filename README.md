# tcore — headless spot trading core (Binance Spot **Testnet** only)

A single-process Python 3.12 / asyncio trading core built for correctness under failure:
every order has a write-ahead intent fsync'd before it is sent, the exchange is the source of
truth, every boot runs a fail-closed reconcile, and any unexplained state stops trading
(`HALTED_NEEDS_RECONCILE`) instead of guessing. Paper/testnet only: the config refuses any base
URL other than `https://testnet.binance.vision`.

> Not financial software and not a strategy: the bundled breakout signal exists only to drive
> the system end to end.

---

## 1. Architecture

```
presentation   cli.py (argparse) · runner.py (wiring, loops, shutdown) · operator.py (report/resolve)
               benchmark.py (spike S2) · smoke.py (spikes S3/S4) · settings.py
application    StartupReconcile · ProcessTick · ProtectionService · EmergencyClose · EngineCoordinator
               BreakoutSignalSource · ports (ExchangePort, StateRepositoryPort, ClockPort, AlertPort,
               ParamGatePort, SignalSourcePort)
domain         frozen Position + state_hash · FSM · deterministic ids · quantize · pricing · reconcile
               (pure, no I/O, Decimal only)
infrastructure SQLite WAL repo (single writer thread, synchronous=FULL) · Binance REST (HMAC) / WS
               bookTicker · Pydantic config + bounds · logging alert sink · system clock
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
| Entry: `PENDING_BUY` + ENTRY INTENT + the passed decision audit row commit in **one** transaction (one fsync) before the POST | `ProcessTickUseCase`, `insert_position_with_intent` |
| Every FSM step re-seals `state_hash = sha256(9 fields)`; a mismatch on read halts | `domain/model.py`, `sqlite_repo.py` |
| Unknown outcome (timeout/5xx) is never blindly retried: query by cid first; `/myTrades` loads fills | `orders.resolve_order`, `load_fills` |
| Emergency sell `attempt` advances **only** on a definitive non-execution; unresolvable → `RECONCILE_MISMATCH` + HALT | `emergency_close.py` |
| OCO attempts 0..2 (0 = original, 1..2 = operator re-protect): a list id is never reused | `ids`, `reconcile.py`, `operator.py` |
| New entries blocked while any journal row is `UNKNOWN`, during 429 `Retry-After`, on stale ticks, on WS loss, on shutdown | `EngineCoordinator` |
| Optimistic lock on every position update (`WHERE version = ?`) | `sqlite_repo.py` |

### Runtime states (in memory)

`STARTING → RECONCILING → RUNNING ↔ DEGRADED_NO_ENTRIES → HALTED_NEEDS_RECONCILE`

Degrade reasons: `UNKNOWN_ORDERS`, `RATE_LIMIT`, `STALE:<SYM>`, `FEED:<SYM>`, `SHUTDOWN`.
`HALTED_NEEDS_RECONCILE` is terminal for the process: the runner stops and exits with code 4;
protective OCOs stay on the exchange.

---

## 2. Install

```bash
python3.12 -m venv .venv && . .venv/bin/activate
pip install -e '.[dev]'
pytest                       # 387 tests, ~7 s, no network (localhost only)
ruff check src tests && ruff format --check src tests && mypy
```

Runtime dependencies: `aiohttp`, `pydantic` (v2). Everything else is stdlib.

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

`run`: SQLite (pragmas verified) → REST + time sync → `exchangeInfo` filters → **startup reconcile**
→ only then WS `bookTicker` (one connection per symbol) and the protected-position sync loop
(`sync_interval_ms`, default 2000). WS stall/close → `DEGRADED_NO_ENTRIES`, reconnect with exponential
backoff + jitter (500 ms … 30 s), REST time resync, back to `RUNNING` after the first fresh tick.
`SIGINT`/`SIGTERM`: entries are blocked at once, the step in flight finishes (a tick handler is never
cancelled mid-request), every per-symbol lock is awaited, then WS, HTTP session and SQLite close.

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

Accept if (b) p99 ≤ 20 ms (ADR-0 A3). Container measurement (L4, 3 × 500 iterations, ext4 on virtio,
1 vCPU, SQLite 3.45.1): (a) p50 0.34 / p99 0.60–0.75 / max 1.3–2.3 ms; (b) p50 0.96–0.98 /
p99 1.97–2.30 / max 2.9–4.5 ms.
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
| `EXCHANGE_PROTOCOL` | response did not match the API contract | Possible API change: do not resume; capture logs, update the adapter, re-run `smoke-testnet`. |
| `CLOCK_DRIFT` | time resync failed (RTT/offset beyond limits) | Check NTP (`chronyc tracking`), network latency to the venue; then `run`. |
| `RECONCILE_FAILED`, `RECONCILE_INVARIANT`, `UNCONFIGURED_SYMBOL` | reconcile could not complete / active position on a symbol not in `TCORE_SYMBOLS` | Fix connectivity or `TCORE_SYMBOLS`, then `run`. |
| `STORAGE_FAILURE`, `UNEXPECTED_ERROR`, `STARTUP_FAILED` | storage error or a bug | Keep logs and the DB; investigate before restarting. |
| `DUST_POSITION`, `DUST_RESIDUAL`, `RATE_LIMITED`, `EMERGENCY_REJECTED` | warnings, not halts | No action required; recurring `RATE_LIMITED` means lowering request rate. |

Deploy as a systemd service with `Restart=no` (a halt must not auto-restart into a loop) and
`KillSignal=SIGTERM`, `TimeoutStopSec=45` (longer than `shutdown_grace_s`).

## 7. Open items (UNVERIFIED)
- **S2** on the VDS disk (container numbers above are L4 for the container only).
- **S3** `newClientOrderId` reuse after a final status on the real testnet.
- **S4** live OCO parameter names, WS endpoint, `/ticker/price`, `Retry-After` units.
- Testnet accounts being pre-funded (motivates `TCORE_RESERVED_BALANCES`): from memory, confirm on first `--show`.
- Hard envelopes are developer assumptions.
