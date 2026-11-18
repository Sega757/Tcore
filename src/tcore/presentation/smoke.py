"""`tcore smoke-testnet`: connectivity checks and the open spikes S3/S4 against a live venue.

Always (read-only): /api/v3/time (+ TimeSync RTT/offset), /api/v3/exchangeInfo filters,
/api/v3/ticker/price, 3 live bookTicker ticks over the websocket.

--verify-orders (places and cancels real testnet orders on a minimal lot):
  S3  newClientOrderId semantics: a resting GTC buy far below market, then
      (1) the same cid again while it is open  -> expected: rejected as duplicate;
      (2) cancel, then the same cid again      -> observed and reported (the open question).
  S4  /api/v3/orderList/oco with aboveType/belowType: buys a minimal lot by IOC if the base
      balance is insufficient, places TP LIMIT_MAKER + SL STOP_LOSS_LIMIT, checks both legs are
      open, cancels the list. Everything this command places is cancelled in `finally`.
Smoke orders use strategy id "smoke" (tcore prefix): if cleanup fails, the runtime will see
them as ORPHAN_ORDER and refuse to start (fail-closed); cancel them on the exchange UI.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from decimal import ROUND_UP, Decimal
from typing import TypeVar

from tcore.application.errors import ExchangeError, OrderRejectedError
from tcore.application.ports import ClockPort, OrderStatus
from tcore.domain import ids
from tcore.domain.quantize import SymbolFilters, floor_to_step
from tcore.infrastructure.binance.rest import BinanceSpotRestClient
from tcore.infrastructure.binance.ws import BookTickerStream

T = TypeVar("T")
SMOKE_STRATEGY = "smoke"


@dataclass
class Check:
    name: str
    ok: bool
    detail: str


@dataclass
class SmokeReport:
    checks: list[Check] = field(default_factory=list)
    leftovers: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return all(c.ok for c in self.checks) and not self.leftovers

    def render(self) -> str:
        lines = [f"[{'PASS' if c.ok else 'FAIL'}] {c.name}: {c.detail}" for c in self.checks]
        if self.leftovers:
            lines.append(f"[FAIL] cleanup: orders possibly still open: {self.leftovers}")
        lines.append("SMOKE: " + ("PASS" if self.ok else "FAIL"))
        return "\n".join(lines)


def _qty_for(notional: Decimal, price: Decimal, f: SymbolFilters) -> Decimal:
    raw = (notional / price / f.step_size).to_integral_value(rounding=ROUND_UP) * f.step_size
    return max(raw, f.min_qty)


class SmokeTest:
    def __init__(
        self,
        rest: BinanceSpotRestClient,
        ws_url: str,
        symbol: str,
        clock: ClockPort,
        *,
        ticks_needed: int = 3,
        ws_timeout_s: float = 15.0,
    ) -> None:
        self.rest, self.ws_url, self.symbol, self.clock = rest, ws_url, symbol, clock
        self.ticks_needed, self.ws_timeout_s = ticks_needed, ws_timeout_s
        self.report = SmokeReport()
        self._open_cids: set[str] = set()
        self._open_lists: set[str] = set()

    async def _check(self, name: str, fn: Callable[[], Awaitable[str]]) -> bool:
        try:
            detail = await fn()
        except (ExchangeError, OSError, AssertionError, TimeoutError) as exc:
            self.report.checks.append(Check(name, False, f"{type(exc).__name__}: {exc}"))
            return False
        self.report.checks.append(Check(name, True, detail))
        return True

    async def run(self, *, verify_orders: bool) -> SmokeReport:
        filters: list[SymbolFilters] = []

        async def time_check() -> str:
            offset = await self.rest.sync_time()
            return f"server offset {offset} ms, recvWindow {self.rest.time.recv_window_ms} ms"

        async def info_check() -> str:
            f = await self.rest.get_symbol_filters(self.symbol)
            filters.append(f)
            return f"step={f.step_size} tick={f.tick_size} minQty={f.min_qty} minNotional={f.min_notional}"

        async def price_check() -> str:
            return f"{self.symbol} {await self.rest.get_reference_price(self.symbol)}"

        async def ws_check() -> str:
            stream = BookTickerStream(self.ws_url, self.symbol, self.clock, read_timeout_s=self.ws_timeout_s)
            got = []
            async with stream:
                for _ in range(self.ticks_needed):
                    t = await stream.next_tick()
                    got.append(f"u={t.update_id} {t.bid}/{t.ask}")
            return f"{stream.url}: " + "; ".join(got)

        await self._check("REST /api/v3/time + TimeSync", time_check)
        await self._check("REST /api/v3/exchangeInfo", info_check)
        await self._check("REST /api/v3/ticker/price", price_check)
        await self._check(f"WS bookTicker x{self.ticks_needed}", ws_check)
        if verify_orders and filters:
            try:
                await self._check("S3 newClientOrderId semantics", lambda: self._s3(filters[0]))
                await self._check("S4 orderList/oco aboveType/belowType", lambda: self._s4(filters[0]))
            finally:
                await self._cleanup()
        elif verify_orders:
            self.report.checks.append(Check("order checks", False, "skipped: exchangeInfo failed"))
        return self.report

    def _cid(self, tag: str, leg: ids.Leg = ids.Leg.ENTRY) -> str:
        return ids.client_order_id(SMOKE_STRATEGY, self.symbol, f"{tag}-{self.clock.now_ms()}", leg, 0)

    async def _s3(self, f: SymbolFilters) -> str:
        ref = await self.rest.get_reference_price(self.symbol)
        price = floor_to_step(ref / 2, f.tick_size)
        qty = _qty_for(f.min_notional * Decimal("1.2"), price, f)
        cid = self._cid("s3")
        first = await self.rest.place_resting_limit_buy(self.symbol, cid, qty, price)
        self._open_cids.add(cid)
        assert first.status is OrderStatus.ACKED, f"resting order expected NEW, got {first.status.value}"
        try:
            await self.rest.place_resting_limit_buy(self.symbol, cid, qty, price)
        except OrderRejectedError as exc:
            dup_open = f"duplicate while open rejected ({exc.exchange_code})"
        else:
            raise AssertionError("duplicate newClientOrderId accepted while the first order is open")
        await self.rest.cancel_order(self.symbol, cid)
        self._open_cids.discard(cid)
        try:
            again = await self.rest.place_resting_limit_buy(self.symbol, cid, qty, price)
        except OrderRejectedError as exc:
            reuse = f"reuse after cancel REJECTED ({exc.exchange_code})"
        else:
            self._open_cids.add(cid)
            reuse = f"reuse after cancel ACCEPTED (status {again.status.value})"
            await self.rest.cancel_order(self.symbol, cid)
            self._open_cids.discard(cid)
        return f"{dup_open}; {reuse}; qty={qty} @ {price}"

    async def _s4(self, f: SymbolFilters) -> str:
        ref = await self.rest.get_reference_price(self.symbol)
        qty = _qty_for(f.min_notional * Decimal("1.5"), ref * Decimal("0.95"), f)
        bought = ""
        bought_qty = Decimal(0)
        if floor_to_step(await self.rest.get_asset_balance(f.base_asset), f.step_size) < qty:
            cid = self._cid("s4buy")
            limit = floor_to_step(ref * Decimal("1.01"), f.tick_size)
            r = await self.rest.place_entry_ioc(self.symbol, cid, qty, limit)
            assert r.executed_qty > 0, f"could not buy a test lot (IOC {r.status.value})"
            bought = f"bought {r.executed_qty} by IOC; "
            bought_qty = r.executed_qty
            qty = floor_to_step(min(qty, await self.rest.get_asset_balance(f.base_asset)), f.step_size)
        oco = ids.oco_client_order_ids(SMOKE_STRATEGY, self.symbol, f"s4-{self.clock.now_ms()}", 0)
        tp = floor_to_step(ref * Decimal("1.05"), f.tick_size)
        stop = floor_to_step(ref * Decimal("0.95"), f.tick_size)
        stop_limit = floor_to_step(stop * Decimal("0.995"), f.tick_size)
        res = await self.rest.place_protective_oco(self.symbol, oco, qty, tp, stop, stop_limit)
        self._open_lists.add(oco.list_id)
        open_ids = set(await self.rest.get_open_order_ids(self.symbol))
        legs_open = {oco.take_profit_id, oco.stop_loss_id} <= open_ids
        await self.rest.cancel_order_list(self.symbol, oco.list_id)
        self._open_lists.discard(oco.list_id)
        assert legs_open, "OCO accepted but legs not visible in openOrders"
        if bought_qty > 0:  # give the test lot back so the base balance returns to its reserve
            back = floor_to_step(min(bought_qty, await self.rest.get_asset_balance(f.base_asset)), f.step_size)
            if back * ref >= f.min_notional:
                await self.rest.place_market_sell(self.symbol, self._cid("s4sell"), back)
                bought += f"sold back {back}; "
        return (
            f"{bought}OCO list {res.order_list_id} ({res.list_order_status}) qty={qty} "
            f"TP={tp} SL={stop}/{stop_limit}; legs open; cancelled"
        )

    async def _cleanup(self) -> None:
        for cid in list(self._open_cids):
            with contextlib.suppress(ExchangeError):
                await self.rest.cancel_order(self.symbol, cid)
                self._open_cids.discard(cid)
        for list_id in list(self._open_lists):
            with contextlib.suppress(ExchangeError):
                await self.rest.cancel_order_list(self.symbol, list_id)
                self._open_lists.discard(list_id)
        self.report.leftovers = sorted(self._open_cids | self._open_lists)


async def with_timeout(coro: Awaitable[T], seconds: float) -> T:
    return await asyncio.wait_for(coro, timeout=seconds)
