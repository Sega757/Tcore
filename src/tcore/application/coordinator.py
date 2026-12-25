"""Runtime state (in memory, never persisted) and per-symbol serialization.

STARTING -> RECONCILING -> RUNNING <-> DEGRADED_NO_ENTRIES; any -> HALTED_NEEDS_RECONCILE.
HALTED is terminal for the process: leaving it requires operator resolution and restart.

Entries are allowed only in RUNNING with no degrade reason. Degrade reasons:
- UNKNOWN_ORDERS   : at least one order_journal row in UNKNOWN (checked live from storage)
- RATE_LIMIT       : until now >= rate_limited_until (monotonic ms, from 429 Retry-After),
                     or while the observed rate budget says degrade (TCORE-AUD-1.2)
- STALE:<SYMBOL>   : last tick for symbol older than max_tick_age_ms (monotonic domain)
- FEED:<SYMBOL>    : market-data stream for symbol is down (reconnect with backoff)
- SHUTDOWN         : entries blocked for a graceful stop

Raw reasons are runtime labels, not audit codes: symbols contain digits/dashes and
":" is not allowed in an AuditRecord reject_code. normalize_reject_code maps any
reason to a valid code before it lands in decision_audit_log.
"""

from __future__ import annotations

import asyncio
import re
from enum import Enum

from tcore.application.errors import (
    ClockDriftError,
    ExchangeError,
    RateLimitExceededError,
)
from tcore.application.ports import (
    AlertPort,
    AlertSeverity,
    ClockPort,
    ExchangePort,
    OrderStatus,
    RateBudgetPort,
    StateRepositoryPort,
)
from tcore.domain.errors import StateIntegrityError

DEFAULT_RATE_LIMIT_PAUSE_MS = 60_000
REASON_UNKNOWN_ORDERS = "UNKNOWN_ORDERS"
REASON_RATE_LIMIT = "RATE_LIMIT"
REASON_SHUTDOWN = "SHUTDOWN"

_REJECT_CODE_RE = re.compile(r"^[A-Z][A-Z0-9_]{1,63}$")
_SANITISE_RE = re.compile(r"[^A-Z0-9_]+")


def normalize_reject_code(reason: str | None) -> str:
    """Map a raw degrade reason to an audit reject_code matching ^[A-Z][A-Z0-9_]{1,63}$.

    STALE:<SYM> -> STALE_TICK and FEED:<SYM> -> FEED_UNAVAILABLE (both carry a symbol
    with digits/dashes and a colon, which AuditRecord rejects). Any other value is
    uppercased, sanitized and length-capped; if nothing valid remains the generic
    ENTRIES_BLOCKED is used. A signal arriving during a degrade therefore never
    raises InvariantViolationError -> UNEXPECTED_ERROR halt.
    """
    if not reason:
        return "ENTRIES_BLOCKED"
    if reason.startswith("STALE:"):
        return "STALE_TICK"
    if reason.startswith("FEED:"):
        return "FEED_UNAVAILABLE"
    candidate = _SANITISE_RE.sub("_", reason.upper()).strip("_")[:64]
    if _REJECT_CODE_RE.fullmatch(candidate):
        return candidate
    return "ENTRIES_BLOCKED"


class RuntimeStatus(str, Enum):
    STARTING = "STARTING"
    RECONCILING = "RECONCILING"
    RUNNING = "RUNNING"
    DEGRADED_NO_ENTRIES = "DEGRADED_NO_ENTRIES"
    HALTED_NEEDS_RECONCILE = "HALTED_NEEDS_RECONCILE"


class EngineCoordinator:
    def __init__(
        self,
        repo: StateRepositoryPort,
        clock: ClockPort,
        alerts: AlertPort,
        rate_budget: RateBudgetPort | None = None,
    ) -> None:
        self._repo = repo
        self._clock = clock
        self._alerts = alerts
        self._rate_budget = rate_budget
        self._status = RuntimeStatus.STARTING
        self._reasons: set[str] = set()
        self._locks: dict[str, asyncio.Lock] = {}
        self._rate_limited_until_monotonic_ms = 0
        self.halt_reason: str | None = None

    # ---- state ------------------------------------------------------------------------------

    @property
    def status(self) -> RuntimeStatus:
        return self._status

    @property
    def degrade_reasons(self) -> frozenset[str]:
        return frozenset(self._reasons)

    @property
    def is_halted(self) -> bool:
        return self._status is RuntimeStatus.HALTED_NEEDS_RECONCILE

    def lock(self, symbol: str) -> asyncio.Lock:
        if symbol not in self._locks:
            self._locks[symbol] = asyncio.Lock()
        return self._locks[symbol]

    def all_locks(self) -> tuple[asyncio.Lock, ...]:
        return tuple(self._locks.values())

    def begin_reconcile(self) -> None:
        if self._status is not RuntimeStatus.STARTING:
            raise RuntimeError(f"begin_reconcile from {self._status.value}")
        self._status = RuntimeStatus.RECONCILING

    def finish_reconcile(self) -> RuntimeStatus:
        if self.is_halted:
            return self._status
        if self._status is not RuntimeStatus.RECONCILING:
            raise RuntimeError(f"finish_reconcile from {self._status.value}")
        self._status = RuntimeStatus.RUNNING
        self._recompute()
        return self._status

    async def halt(self, code: str, message: str) -> None:
        if self.is_halted:
            return
        self._status = RuntimeStatus.HALTED_NEEDS_RECONCILE
        self.halt_reason = code
        await self._alerts.alert(AlertSeverity.CRITICAL, code, message)

    def add_reason(self, reason: str) -> None:
        self._reasons.add(reason)
        self._recompute()

    def clear_reason(self, reason: str) -> None:
        self._reasons.discard(reason)
        self._recompute()

    def note_rate_limit(self, retry_after_ms: int | None) -> None:
        """429 Retry-After: pause deadlines live in the monotonic domain (TCORE-AUD-1.12)."""
        pause = retry_after_ms if retry_after_ms is not None else DEFAULT_RATE_LIMIT_PAUSE_MS
        self._rate_limited_until_monotonic_ms = max(self._rate_limited_until_monotonic_ms, self._clock.monotonic_ms() + pause)
        self.add_reason(REASON_RATE_LIMIT)

    def _recompute(self) -> None:
        if self._status in (RuntimeStatus.RUNNING, RuntimeStatus.DEGRADED_NO_ENTRIES):
            self._status = RuntimeStatus.DEGRADED_NO_ENTRIES if self._reasons else RuntimeStatus.RUNNING

    async def refresh(self) -> None:
        """Re-evaluate time-, budget- and storage-based degrade reasons."""
        now_mono = self._clock.monotonic_ms()
        paused = now_mono < self._rate_limited_until_monotonic_ms
        budget_degraded = self._rate_budget is not None and self._rate_budget.should_degrade(now_mono)
        if paused or budget_degraded:
            self._reasons.add(REASON_RATE_LIMIT)
        else:
            self._reasons.discard(REASON_RATE_LIMIT)
        if await self._repo.count_orders_with_status(OrderStatus.UNKNOWN) > 0:
            self._reasons.add(REASON_UNKNOWN_ORDERS)
        else:
            self._reasons.discard(REASON_UNKNOWN_ORDERS)
        self._recompute()

    async def entries_allowed(self) -> tuple[bool, str | None]:
        if self.is_halted:
            return False, "HALTED"
        if self._status not in (RuntimeStatus.RUNNING, RuntimeStatus.DEGRADED_NO_ENTRIES):
            return False, self._status.value
        await self.refresh()
        if self._reasons:
            return False, sorted(self._reasons)[0]
        return True, None

    # ---- error policy -------------------------------------------------------------------------

    async def handle_error(self, exc: BaseException, exchange: ExchangePort) -> None:
        """Apply the runtime policy for an error that escaped a use-case step."""
        if isinstance(exc, StateIntegrityError):
            await self.halt("STATE_CORRUPTION", str(exc))
        elif isinstance(exc, RateLimitExceededError):
            self.note_rate_limit(exc.retry_after_ms)
            await self._alerts.alert(AlertSeverity.WARNING, exc.code, str(exc))
        elif isinstance(exc, ClockDriftError):
            try:
                await exchange.sync_time()
            except ExchangeError as again:
                await self.halt("CLOCK_DRIFT", f"resync failed: {again}")
            else:
                await self._alerts.alert(AlertSeverity.WARNING, exc.code, "clock resynced")
        elif isinstance(exc, ExchangeError) and exc.halts:
            await self.halt(exc.code, str(exc))
        elif isinstance(exc, ExchangeError):
            await self._alerts.alert(AlertSeverity.WARNING, exc.code, str(exc))
        else:
            await self.halt("UNEXPECTED_ERROR", f"{type(exc).__name__}: {exc}")
