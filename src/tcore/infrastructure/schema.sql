-- tcore storage schema v1. Applied idempotently at startup.
-- Connection-level PRAGMAs (journal_mode, synchronous, foreign_keys, busy_timeout)
-- are set and verified in sqlite_repo.py, not here.

CREATE TABLE IF NOT EXISTS schema_version (
  version INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS positions_state (
  position_id     TEXT PRIMARY KEY,
  strategy_id     TEXT NOT NULL,
  symbol          TEXT NOT NULL,
  signal_id       TEXT NOT NULL,
  state           TEXT NOT NULL CHECK (state IN (
                    'PENDING_BUY','FILLED','PROTECTING','PROTECTED_SL_TP',
                    'EMERGENCY_EXIT','CLOSED','ABANDONED','DUST','RECONCILE_MISMATCH')),
  net_qty         TEXT NOT NULL,
  stop_price      TEXT,
  take_price      TEXT,
  version         INTEGER NOT NULL CHECK (version >= 1),
  state_hash      TEXT NOT NULL CHECK (length(state_hash) = 64),
  created_at_ms   INTEGER NOT NULL,
  updated_at_ms   INTEGER NOT NULL,
  UNIQUE (strategy_id, symbol, signal_id)
);

-- at most one non-terminal position per symbol
CREATE UNIQUE INDEX IF NOT EXISTS uq_active_position_per_symbol ON positions_state(symbol)
  WHERE state NOT IN ('CLOSED','ABANDONED','DUST');

CREATE TABLE IF NOT EXISTS order_journal (
  client_order_id   TEXT PRIMARY KEY CHECK (length(client_order_id) = 36),
  position_id       TEXT NOT NULL REFERENCES positions_state(position_id),
  leg               TEXT NOT NULL CHECK (leg IN ('ENTRY','PROTECT_OCO','EMERGENCY')),
  attempt           INTEGER NOT NULL CHECK (attempt BETWEEN 0 AND 2),
  status            TEXT NOT NULL CHECK (status IN (
                      'INTENT','ACKED','UNKNOWN','FILLED','PARTIALLY_FILLED',
                      'CANCELED','EXPIRED','REJECTED','NOT_FOUND')),
  request_json      TEXT NOT NULL,
  exchange_order_id TEXT,
  executed_qty      TEXT NOT NULL DEFAULT '0',
  error_code        INTEGER,
  created_at_ms     INTEGER NOT NULL,
  updated_at_ms     INTEGER NOT NULL,
  UNIQUE (position_id, leg, attempt)
);

CREATE TABLE IF NOT EXISTS decision_audit_log (
  id                INTEGER PRIMARY KEY AUTOINCREMENT,
  ts_ms             INTEGER NOT NULL,
  source            TEXT NOT NULL CHECK (source IN ('STRATEGY','AI_PROPOSAL','OPERATOR','RECONCILE')),
  payload_json      TEXT NOT NULL,
  guardrails_passed INTEGER NOT NULL CHECK (guardrails_passed IN (0, 1)),
  reject_code       TEXT,
  CHECK ((guardrails_passed = 1 AND reject_code IS NULL)
      OR (guardrails_passed = 0 AND reject_code IS NOT NULL))
);

-- append-only: integrity of the audit trail, not a business rule
CREATE TRIGGER IF NOT EXISTS audit_no_update BEFORE UPDATE ON decision_audit_log
  BEGIN SELECT RAISE(ABORT, 'audit is append-only'); END;
CREATE TRIGGER IF NOT EXISTS audit_no_delete BEFORE DELETE ON decision_audit_log
  BEGIN SELECT RAISE(ABORT, 'audit is append-only'); END;
