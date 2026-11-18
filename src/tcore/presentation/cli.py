"""tcore command line (stdlib argparse).

  tcore run            --config params.json [--env-file .env]
  tcore reconcile      --config params.json [--env-file .env] --show
  tcore reconcile      --config params.json [--env-file .env] --resolve <position_id> --action CLOSE|PROTECT|ABANDON [--force]
  tcore benchmark-s2   [--iterations 500] [--warmup 20] --db-path <new file> [--json]
  tcore smoke-testnet  --config params.json [--env-file .env] [--symbol BTCUSDT] [--verify-orders]

Secrets come from the environment (or --env-file; real environment variables win).
Exit codes: 0 ok, 1 usage/refused, 2 config, 3 halted at start, 4 halted at runtime, 5 startup failed.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import logging
import signal
import sys
from collections.abc import Sequence
from pathlib import Path

from tcore.application.errors import ExchangeError, StorageError
from tcore.domain.errors import DomainError, StateIntegrityError
from tcore.infrastructure.alerts import LoggingAlertSink
from tcore.infrastructure.binance.rest import BinanceSpotRestClient
from tcore.infrastructure.bounds import to_risk_params
from tcore.infrastructure.clock import SystemClock
from tcore.infrastructure.config import ConfigError
from tcore.infrastructure.sqlite_repo import SqliteStateRepository
from tcore.presentation.benchmark import run_benchmark
from tcore.presentation.operator import OperatorAction, OperatorError, build_report, resolve
from tcore.presentation.runner import ExitCode, Runner
from tcore.presentation.settings import RuntimeSettings, load_settings
from tcore.presentation.smoke import SmokeTest

log = logging.getLogger("tcore.cli")


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="tcore", description="Headless spot trading core (Binance Spot Testnet).")
    p.add_argument("--log-level", default="INFO", choices=["DEBUG", "INFO", "WARNING", "ERROR"])
    sub = p.add_subparsers(dest="command", required=True)

    def with_config(sp: argparse.ArgumentParser) -> None:
        sp.add_argument("--config", required=True, type=Path, help="params JSON (bounds + params)")
        sp.add_argument("--env-file", type=Path, default=None, help="KEY=VALUE file with secrets/paths")

    run = sub.add_parser("run", help="start the trading runtime")
    with_config(run)

    rec = sub.add_parser("reconcile", help="inspect or resolve DB vs exchange state")
    with_config(rec)
    mode = rec.add_mutually_exclusive_group(required=True)
    mode.add_argument("--show", action="store_true", help="dry-run the startup classifier and print the report")
    mode.add_argument("--resolve", metavar="POSITION_ID", help="resolve a RECONCILE_MISMATCH position")
    rec.add_argument("--action", choices=[a.value for a in OperatorAction])
    rec.add_argument("--force", action="store_true", help="skip exchange flatness checks for CLOSE/ABANDON")
    rec.add_argument("--audit-limit", type=int, default=15)

    bench = sub.add_parser("benchmark-s2", help="spike S2: fsync and hot-path latency on this disk")
    bench.add_argument("--iterations", type=int, default=500)
    bench.add_argument("--warmup", type=int, default=20)
    bench.add_argument("--db-path", type=Path, required=True, help="new SQLite file on the disk under test")
    bench.add_argument("--json", action="store_true", help="print machine-readable JSON instead of the table")

    smoke = sub.add_parser("smoke-testnet", help="spikes S3/S4: live connectivity and order semantics")
    with_config(smoke)
    smoke.add_argument("--symbol", default=None)
    smoke.add_argument("--verify-orders", action="store_true", help="place and cancel minimal testnet orders")
    return p


def _install_signals(runner: Runner) -> None:
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        # NotImplementedError/RuntimeError: platform without signals or not the main thread
        with contextlib.suppress(NotImplementedError, RuntimeError):
            loop.add_signal_handler(sig, runner.request_stop)


async def cmd_run(settings: RuntimeSettings) -> int:
    runner = Runner(settings)
    _install_signals(runner)
    code = await runner.run()
    log.info("runtime exited with %s (%d)", code.name, code.value)
    return int(code)


async def _open(settings: RuntimeSettings) -> tuple[SqliteStateRepository, BinanceSpotRestClient]:
    repo = SqliteStateRepository(settings.db_path)
    await repo.initialize()
    rest = BinanceSpotRestClient(settings.rest_url, settings.api_key, settings.api_secret, timeout_s=settings.http_timeout_s)
    await rest.open()
    try:
        await rest.sync_time()
    except BaseException:
        await rest.close()
        await repo.close()
        raise
    return repo, rest


async def cmd_reconcile_show(settings: RuntimeSettings, audit_limit: int) -> int:
    repo, rest = await _open(settings)
    try:
        filters = {s: await rest.get_symbol_filters(s) for s in settings.symbols}
        report = await build_report(repo, rest, settings.symbols, filters, audit_limit, settings.reserved_balances)
    finally:
        await rest.close()
        await repo.close()
    print(report.render())
    return int(ExitCode.HALTED_AT_START) if report.would_halt else int(ExitCode.OK)


async def cmd_reconcile_resolve(settings: RuntimeSettings, position_id: str, action: OperatorAction, force: bool) -> int:
    repo, rest = await _open(settings)
    try:
        result = await resolve(
            repo=repo,
            rest=rest,
            clock=SystemClock(),
            alerts=LoggingAlertSink(),
            params=to_risk_params(settings.params),
            position_id=position_id,
            action=action,
            force=force,
            reserved=settings.reserved_balances,
        )
    except OperatorError as exc:
        print(f"REFUSED: {exc}", file=sys.stderr)
        return int(ExitCode.USAGE)
    except StateIntegrityError as exc:
        print(f"REFUSED: stored state failed verification, never auto-resolved: {exc}", file=sys.stderr)
        return int(ExitCode.USAGE)
    finally:
        await rest.close()
        await repo.close()
    print(
        f"RESOLVED {result.position_id}: {result.action.value} -> {result.new_state.value} "
        f"(audit #{result.audit_id}) {result.detail}"
    )
    return int(ExitCode.OK)


async def cmd_benchmark(iterations: int, warmup: int, db_path: Path, as_json: bool) -> int:
    result = await run_benchmark(iterations, db_path, warmup)
    print(result.to_json() if as_json else result.render())
    return int(ExitCode.OK)


async def cmd_smoke(settings: RuntimeSettings, symbol: str | None, verify_orders: bool) -> int:
    sym = symbol or settings.symbols[0]
    rest = BinanceSpotRestClient(settings.rest_url, settings.api_key, settings.api_secret, timeout_s=settings.http_timeout_s)
    await rest.open()
    try:
        report = await SmokeTest(rest, settings.ws_url, sym, SystemClock()).run(verify_orders=verify_orders)
    finally:
        await rest.close()
    print(report.render())
    return int(ExitCode.OK) if report.ok else int(ExitCode.USAGE)


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(level=args.log_level, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    try:
        if args.command == "benchmark-s2":
            if args.iterations < 1:
                print("--iterations must be >= 1", file=sys.stderr)
                return int(ExitCode.USAGE)
            return asyncio.run(cmd_benchmark(args.iterations, args.warmup, args.db_path, args.json))
        settings = load_settings(args.config, args.env_file)
        if args.command == "run":
            return asyncio.run(cmd_run(settings))
        if args.command == "reconcile":
            if args.show:
                return asyncio.run(cmd_reconcile_show(settings, args.audit_limit))
            if not args.action:
                print("--resolve requires --action CLOSE|PROTECT|ABANDON", file=sys.stderr)
                return int(ExitCode.USAGE)
            return asyncio.run(cmd_reconcile_resolve(settings, args.resolve, OperatorAction(args.action), args.force))
        if args.command == "smoke-testnet":
            return asyncio.run(cmd_smoke(settings, args.symbol, args.verify_orders))
    except ConfigError as exc:
        print(str(exc), file=sys.stderr)
        return int(ExitCode.CONFIG)
    except FileExistsError as exc:
        print(str(exc), file=sys.stderr)
        return int(ExitCode.USAGE)
    except (ExchangeError, StorageError, DomainError) as exc:
        print(f"{type(exc).__name__}: {exc}", file=sys.stderr)
        return int(ExitCode.STARTUP_FAILED)
    return int(ExitCode.USAGE)


if __name__ == "__main__":
    raise SystemExit(main())
