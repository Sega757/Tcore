"""Shared order helpers for use cases: resolve unknown outcomes, load fills, journal, audit."""

from __future__ import annotations

import json
from decimal import Decimal
from typing import Any

from tcore.application.errors import ExchangeProtocolError
from tcore.application.ports import (
    AuditRecord,
    AuditSource,
    ClockPort,
    ExchangePort,
    OrderResult,
    OrderStatus,
    OrderStatusUpdate,
    StateRepositoryPort,
)
from tcore.domain import ids
from tcore.domain.model import Position
from tcore.domain.quantize import Fill

QUERY_ATTEMPTS = 3
QUERY_INTERVAL_MS = 1000
FINAL_STATUSES = frozenset(
    {OrderStatus.FILLED, OrderStatus.PARTIALLY_FILLED, OrderStatus.EXPIRED, OrderStatus.CANCELED, OrderStatus.REJECTED}
)


async def resolve_order(
    exchange: ExchangePort,
    clock: ClockPort,
    symbol: str,
    client_order_id: str,
    attempts: int = QUERY_ATTEMPTS,
    interval_ms: int = QUERY_INTERVAL_MS,
) -> tuple[OrderResult, int]:
    """Query by cid until a final status is seen. Returns (last result, NOT_FOUND observations).

    A non-final last result (NOT_FOUND or ACKED) means the outcome is still unresolved.
    """
    not_found = 0
    result = OrderResult(client_order_id, None, OrderStatus.NOT_FOUND, Decimal(0))
    for n in range(attempts):
        result = await exchange.query_order(symbol, client_order_id)
        if result.status in FINAL_STATUSES:
            return result, not_found
        if result.status is OrderStatus.NOT_FOUND:
            not_found += 1
        if n < attempts - 1:
            await clock.sleep_ms(interval_ms)
    return result, not_found


async def load_fills(exchange: ExchangePort, symbol: str, result: OrderResult) -> tuple[Fill, ...]:
    """Fills from the order response, or from /myTrades when the response has none (query by cid)."""
    if result.executed_qty == 0:
        return ()
    fills = result.fills
    if not fills:
        if result.exchange_order_id is None:
            raise ExchangeProtocolError(f"{result.client_order_id}: executed without exchange order id")
        fills = await exchange.get_order_fills(symbol, result.exchange_order_id)
    total = sum((f.qty for f in fills), Decimal(0))
    if total != result.executed_qty:
        raise ExchangeProtocolError(f"{result.client_order_id}: fills sum {total} != executed {result.executed_qty}")
    return fills


async def journal_result(repo: StateRepositoryPort, clock: ClockPort, result: OrderResult, error_code: int | None = None) -> None:
    await repo.update_order_status(
        OrderStatusUpdate(
            client_order_id=result.client_order_id,
            status=result.status,
            exchange_order_id=result.exchange_order_id,
            executed_qty=result.executed_qty,
            error_code=error_code,
            updated_at_ms=clock.now_ms(),
        )
    )


async def journal_status(
    repo: StateRepositoryPort, clock: ClockPort, client_order_id: str, status: OrderStatus, error_code: int | None = None
) -> None:
    await repo.update_order_status(OrderStatusUpdate(client_order_id, status, None, Decimal(0), error_code, clock.now_ms()))


async def audit(
    repo: StateRepositoryPort,
    clock: ClockPort,
    source: AuditSource,
    payload: dict[str, Any],
    reject_code: str | None,
) -> int:
    return await repo.append_audit(
        AuditRecord(
            ts_ms=clock.now_ms(),
            source=source,
            payload_json=json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str),
            guardrails_passed=reject_code is None,
            reject_code=reject_code,
        )
    )


async def current_oco_ids(repo: StateRepositoryPort, position: Position) -> ids.OcoClientOrderIds:
    """OCO ids of the latest journaled protection attempt (0 unless an operator re-protected)."""
    attempts = [e.attempt for e in await repo.get_orders_for_position(position.position_id) if e.leg is ids.Leg.PROTECT_OCO]
    return ids.oco_client_order_ids(position.strategy_id, position.symbol, position.signal_id, max(attempts, default=0))
