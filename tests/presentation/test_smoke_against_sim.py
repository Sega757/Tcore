"""smoke-testnet logic verified offline against the stateful simulator (live run closes S3/S4)."""

from __future__ import annotations

import asyncio
from decimal import Decimal

from tcore.infrastructure.binance.rest import BinanceSpotRestClient
from tcore.infrastructure.clock import SystemClock
from tcore.presentation.smoke import SmokeTest
from tcore.sim.exchange import SimExchange, serve
from tests.e2e.harness import KEY, SECRET, SYM, push, run


async def _smoke(sim: SimExchange, verify: bool) -> tuple[SmokeTest, object]:
    async with serve(sim) as ep:
        rest = BinanceSpotRestClient(ep.rest_url, KEY, SECRET, timeout_s=2.0)
        await rest.open()
        try:
            smoke = SmokeTest(rest, ep.ws_url, SYM, SystemClock(), ws_timeout_s=3.0)
            feeder = asyncio.create_task(_feed(sim))
            report = await smoke.run(verify_orders=verify)
            feeder.cancel()
            return smoke, report
        finally:
            await rest.close()


async def _feed(sim: SimExchange) -> None:
    n = 0
    while True:
        await asyncio.sleep(0.05)
        n += 1
        await push(sim, "59999.99", "60000.00")


def test_read_only_smoke_passes() -> None:
    sim = SimExchange(KEY, SECRET)
    smoke, _ = run(_smoke(sim, verify=False))
    assert smoke.report.ok, smoke.report.render()
    names = [c.name for c in smoke.report.checks]
    assert names == ["REST /api/v3/time + TimeSync", "REST /api/v3/exchangeInfo", "REST /api/v3/ticker/price", "WS bookTicker x3"]
    assert not any(m == "POST" for m, _ in sim.request_log)


def test_order_smoke_s3_s4_and_cleanup() -> None:
    sim = SimExchange(KEY, SECRET, balances={"USDT": Decimal("1000"), "BTC": Decimal(0)})
    smoke, _ = run(_smoke(sim, verify=True))
    rendered = smoke.report.render()
    assert smoke.report.ok, rendered
    s3 = next(c for c in smoke.report.checks if c.name.startswith("S3"))
    assert "duplicate while open rejected (-2010)" in s3.detail and "reuse after cancel ACCEPTED" in s3.detail
    s4 = next(c for c in smoke.report.checks if c.name.startswith("S4"))
    assert "legs open; cancelled" in s4.detail and "sold back" in s4.detail
    assert not [o for o in sim.orders.values() if o.status == "NEW"]  # nothing left on the book
    assert sim.balance("BTC") < Decimal("0.00001")  # only fee dust remains


def test_order_smoke_reports_strict_cid_reuse() -> None:
    sim = SimExchange(KEY, SECRET, balances={"USDT": Decimal("1000"), "BTC": Decimal(0)}, reuse_final_cid=False)
    smoke, _ = run(_smoke(sim, verify=True))
    s3 = next(c for c in smoke.report.checks if c.name.startswith("S3"))
    assert "reuse after cancel REJECTED" in s3.detail


def test_ws_failure_is_reported_not_raised() -> None:
    async def body() -> SmokeTest:
        sim = SimExchange(KEY, SECRET)
        async with serve(sim) as ep:
            rest = BinanceSpotRestClient(ep.rest_url, KEY, SECRET, timeout_s=2.0)
            await rest.open()
            try:
                smoke = SmokeTest(rest, ep.ws_url, SYM, SystemClock(), ws_timeout_s=0.3)  # no feed -> stall
                await smoke.run(verify_orders=False)
                return smoke
            finally:
                await rest.close()

    smoke = run(body())
    assert not smoke.report.ok
    assert "FeedStalledError" in smoke.report.checks[-1].detail
