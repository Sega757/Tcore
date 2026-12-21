# tcore

[![Python 3.12+](https://img.shields.io/badge/python-3.12%2B-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)
[![Mode: Spot Testnet / Paper](https://img.shields.io/badge/mode-Spot%20Testnet%20%2F%20Paper--Only-orange)](#scope)
[![Arithmetic: Decimal-Only](https://img.shields.io/badge/math-Decimal--only-2ea44f)](#invariants)
[![Storage: SQLite WAL](https://img.shields.io/badge/storage-SQLite%20WAL%20(fsync)-003B57?logo=sqlite&logoColor=white)](#invariants)

Deterministic, single-process spot execution core for Binance Spot Testnet, built around write-ahead persistence, strict state transitions, and fail-closed crash recovery.

Status: v0.1.0 core on main; hardening-v0.2.0 track in progress. Spot Testnet and paper-only. Not for unattended mainnet capital.

## Scope

- Execution, order lifecycle FSM, crash recovery, and immutable risk envelopes only.
- Signal generation is decoupled behind SignalSourcePort.
- Any invariant violation, hash mismatch, or unverified exchange divergence halts the engine fail-closed until resolved via the operator CLI.

## Architecture

- `src/tcore/domain/` — pure FSM, deterministic clientOrderId generation, Decimal pricing and tick/step quantization, reconciliation rules (zero I/O).
- `src/tcore/application/` — tick orchestration, OCO protection, emergency exit, startup reconciliation, ports.
- `src/tcore/infrastructure/` — SQLite WAL repository, Binance Spot REST/WS/HMAC adapter, hard parameter bounds, clock, config.
- `src/tcore/presentation/` — CLI, async runner, operator recovery, S2 latency benchmark, Testnet smoke runner.
- `src/tcore/sim/` — deterministic local exchange simulator for offline end-to-end and crash-window testing.

## Invariants

- Write-ahead intent before network dispatch: every order intent is committed to SQLite WAL with fsync before hitting the wire.
- Decimal-only money: no float arithmetic in prices, quantities, fees, quantization, or PnL.
- Tamper-evident state: persisted positions carry a state_hash; operator actions refuse tampered rows and write to decision_audit_log.
- Four crash windows closed on startup: post-WAL/pre-send, post-IOC-fill/pre-persist, post-fill/pre-OCO, and state divergence requiring explicit `--resolve`.
- Operations invariant: deploy under systemd with `Restart=no` so a halted engine never auto-restarts into a loop.

## Quick Start

```bash
python -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"

pytest
ruff check src tests
ruff format --check src tests
mypy
