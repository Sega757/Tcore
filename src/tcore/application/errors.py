"""Typed errors raised through application ports (storage-level failures)."""

from __future__ import annotations


class StorageError(Exception):
    code: str = "STORAGE_ERROR"

    def __init__(self, message: str) -> None:
        super().__init__(f"{self.code}: {message}")
        self.message = message


class RiskSettlementError(StorageError):
    """No OPEN risk reservation to settle/release for a terminal position (TCORE-AUD-1.1).

    Fail-closed: a position closed without its P&L fixation or release must halt the
    runtime and require operator reconciliation, never silently pass."""

    code = "RISK_SETTLEMENT"


class StorageConfigurationError(StorageError):
    """PRAGMA or schema state differs from what the system requires (fail-fast)."""

    code = "STORAGE_CONFIGURATION"


class OptimisticLockError(StorageError):
    """Row version changed since it was read."""

    code = "OPTIMISTIC_LOCK"


class PositionNotFoundError(StorageError):
    code = "POSITION_NOT_FOUND"


class DuplicatePositionError(StorageError):
    """Same (strategy, symbol, signal) already persisted."""

    code = "DUPLICATE_POSITION"


class ActivePositionExistsError(StorageError):
    """uq_active_position_per_symbol: another non-terminal position exists for the symbol."""

    code = "ACTIVE_POSITION_EXISTS"


class DuplicateOrderIntentError(StorageError):
    """client_order_id or (position_id, leg, attempt) already journaled."""

    code = "DUPLICATE_ORDER_INTENT"


class OrderNotFoundError(StorageError):
    code = "ORDER_NOT_FOUND"


class ExchangeError(Exception):
    """Base for all exchange adapter failures. Raw aiohttp/HTTP errors never escape the adapter."""

    code: str = "EXCHANGE_ERROR"
    halts: bool = False

    def __init__(self, message: str) -> None:
        super().__init__(f"{self.code}: {message}")
        self.message = message


class OrderOutcomeUnknownError(ExchangeError):
    """Request may or may not have reached the matching engine. Never blind-retry: query by cid."""

    code = "ORDER_OUTCOME_UNKNOWN"


class ExchangeUnavailableError(ExchangeError):
    """Read-only request failed in transport; safe to retry later."""

    code = "EXCHANGE_UNAVAILABLE"


class ClockDriftError(ExchangeError):
    """-1021 or time sync failed: resync serverTime before the next signed request."""

    code = "CLOCK_DRIFT"


class RateLimitExceededError(ExchangeError):
    code = "RATE_LIMITED"

    def __init__(self, message: str, retry_after_ms: int | None) -> None:
        super().__init__(message)
        self.retry_after_ms = retry_after_ms


class ExchangeBanError(ExchangeError):
    """HTTP 418 (IP auto-ban) or 403 (WAF). Halt immediately."""

    code = "EXCHANGE_BAN"
    halts = True


class ExchangeGeoBlockedError(ExchangeError):
    """HTTP 451 (Unavailable For Legal Reasons): the endpoint refuses this region.

    Persistent configuration-level failure - retrying cannot succeed. Halt so the
    operator can switch the deployment region/endpoint (runbook: EXCHANGE_GEOBLOCKED).
    """

    code = "EXCHANGE_GEOBLOCKED"
    halts = True


class ExchangeAuthError(ExchangeError):
    """Invalid key, signature or permissions. Halt."""

    code = "EXCHANGE_AUTH"
    halts = True


class OrderRejectedError(ExchangeError):
    """Definitive rejection (-2010, -1013 filter failure, ...): order is NOT on the book."""

    code = "ORDER_REJECTED"

    def __init__(self, exchange_code: int, exchange_message: str) -> None:
        super().__init__(f"{exchange_code} {exchange_message}")
        self.exchange_code = exchange_code
        self.exchange_message = exchange_message


class ExchangeApiError(ExchangeError):
    """Any other documented API error code."""

    code = "EXCHANGE_API_ERROR"

    def __init__(self, exchange_code: int, exchange_message: str, http_status: int) -> None:
        super().__init__(f"HTTP {http_status} {exchange_code} {exchange_message}")
        self.exchange_code = exchange_code
        self.exchange_message = exchange_message
        self.http_status = http_status


class ExchangeProtocolError(ExchangeError):
    """Response shape is not what the adapter expects. Fail closed."""

    code = "EXCHANGE_PROTOCOL"
    halts = True


class FeedStalledError(ExchangeError):
    """No market data within the read timeout."""

    code = "FEED_STALLED"


class FeedClosedError(ExchangeError):
    code = "FEED_CLOSED"


class ParamRejectedError(Exception):
    """Parameter proposal outside bounds/envelopes (HARDWARE_REJECT)."""

    code = "HARDWARE_REJECT"

    def __init__(self, reason: str) -> None:
        super().__init__(f"{self.code}: {reason}")
        self.reason = reason
