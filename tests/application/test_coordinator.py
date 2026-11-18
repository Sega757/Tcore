from __future__ import annotations

from pathlib import Path

import pytest

from tcore.application.coordinator import EngineCoordinator, RuntimeStatus
from tcore.application.errors import (
    ClockDriftError,
    ExchangeApiError,
    ExchangeAuthError,
    ExchangeBanError,
    RateLimitExceededError,
)
from tcore.domain.errors import StateIntegrityError
from tests.application.fakes import FakeAlerts, FakeClock, FakeExchange, make_env, run


def test_lifecycle_and_degrade_reasons(tmp_path: Path) -> None:
    async def body() -> None:
        env = await make_env(tmp_path)
        c = env.coordinator
        assert c.status is RuntimeStatus.STARTING
        assert (await c.entries_allowed()) == (False, "STARTING")
        with pytest.raises(RuntimeError):
            c.finish_reconcile()
        c.begin_reconcile()
        assert c.status is RuntimeStatus.RECONCILING
        assert c.finish_reconcile() is RuntimeStatus.RUNNING
        c.add_reason("STALE:BTCUSDT")
        assert c.status is RuntimeStatus.DEGRADED_NO_ENTRIES
        c.clear_reason("STALE:BTCUSDT")
        assert (await c.entries_allowed()) == (True, None)
        await env.repo.close()

    run(body())


def test_rate_limit_expires(tmp_path: Path) -> None:
    async def body() -> None:
        env = await make_env(tmp_path)
        await env.start_running()
        await env.coordinator.handle_error(RateLimitExceededError("429", None), env.exchange)
        assert (await env.coordinator.entries_allowed()) == (False, "RATE_LIMIT")
        env.clock.advance(60_000)
        assert (await env.coordinator.entries_allowed()) == (True, None)
        await env.repo.close()

    run(body())


@pytest.mark.parametrize(
    ("exc", "code"),
    [
        (ExchangeBanError("418"), "EXCHANGE_BAN"),
        (ExchangeAuthError("401"), "EXCHANGE_AUTH"),
        (StateIntegrityError("hash"), "STATE_CORRUPTION"),
        (ValueError("bug"), "UNEXPECTED_ERROR"),
    ],
)
def test_halting_errors(tmp_path: Path, exc: BaseException, code: str) -> None:
    async def body() -> None:
        env = await make_env(tmp_path)
        await env.start_running()
        await env.coordinator.handle_error(exc, env.exchange)
        assert env.coordinator.status is RuntimeStatus.HALTED_NEEDS_RECONCILE
        assert env.coordinator.halt_reason == code
        assert env.alerts.codes() == [code]
        await env.coordinator.halt("AGAIN", "x")  # idempotent
        assert env.alerts.codes() == [code]
        assert (await env.coordinator.entries_allowed()) == (False, "HALTED")
        await env.repo.close()

    run(body())


def test_clock_drift_resync_or_halt(tmp_path: Path) -> None:
    async def body() -> None:
        env = await make_env(tmp_path)
        await env.start_running()
        await env.coordinator.handle_error(ClockDriftError("-1021"), env.exchange)
        assert env.coordinator.status is RuntimeStatus.RUNNING
        assert env.exchange.count("sync_time") == 1

        class Broken(FakeExchange):
            async def sync_time(self) -> int:
                raise ClockDriftError("rtt too high")

        await env.coordinator.handle_error(ClockDriftError("-1021"), Broken())
        assert env.coordinator.halt_reason == "CLOCK_DRIFT"
        await env.repo.close()

    run(body())


def test_non_halting_api_error_only_alerts(tmp_path: Path) -> None:
    async def body() -> None:
        env = await make_env(tmp_path)
        await env.start_running()
        await env.coordinator.handle_error(ExchangeApiError(-1100, "bad param", 400), env.exchange)
        assert env.coordinator.status is RuntimeStatus.RUNNING
        assert env.alerts.codes() == ["EXCHANGE_API_ERROR"]
        await env.repo.close()

    run(body())


def test_per_symbol_lock_is_stable() -> None:
    c = EngineCoordinator(None, FakeClock(), FakeAlerts())  # type: ignore[arg-type]
    assert c.lock("BTCUSDT") is c.lock("BTCUSDT")
    assert c.lock("BTCUSDT") is not c.lock("ETHUSDT")
