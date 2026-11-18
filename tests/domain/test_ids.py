"""Risk: ids rejected by the exchange, non-deterministic retries, manual orders taken as ours."""

from __future__ import annotations

import re
import uuid

import pytest

from tcore.domain import ids
from tcore.domain.errors import InvalidIdentifierError

USER_PATTERN = re.compile(r"^[a-zA-Z0-9-_]{1,36}$")
BINANCE_DOC_PATTERN = re.compile(r"^[\.A-Z\:/a-z0-9_-]{1,36}$")


def _cid(leg: ids.Leg = ids.Leg.ENTRY, attempt: int = 0, signal: str = "sig-1") -> str:
    return ids.client_order_id("strat", "BTCUSDT", signal, leg, attempt)


def test_format_is_prefix_plus_32_hex_and_36_chars() -> None:
    cid = _cid()
    assert cid.startswith("tcr_")
    assert len(cid) == 36
    assert USER_PATTERN.fullmatch(cid)
    assert BINANCE_DOC_PATTERN.fullmatch(cid)


def test_deterministic_across_calls() -> None:
    assert _cid() == _cid()


@pytest.mark.parametrize(
    "a,b",
    [
        ((ids.Leg.ENTRY, 0, "sig-1"), (ids.Leg.ENTRY, 1, "sig-1")),
        ((ids.Leg.ENTRY, 0, "sig-1"), (ids.Leg.EMERGENCY, 0, "sig-1")),
        ((ids.Leg.ENTRY, 0, "sig-1"), (ids.Leg.ENTRY, 0, "sig-2")),
    ],
)
def test_distinct_inputs_give_distinct_ids(a: tuple, b: tuple) -> None:
    assert _cid(*a) != _cid(*b)


def test_oco_ids_are_distinct_ours_and_list_equals_protect_leg() -> None:
    oco = ids.oco_client_order_ids("strat", "BTCUSDT", "sig-1", 0)
    assert len(set(oco.all())) == 3
    assert all(ids.is_our_order(x) for x in oco.all())
    assert oco.list_id == _cid(ids.Leg.PROTECT_OCO)


def test_is_our_order_rejects_manual_and_lookalikes() -> None:
    assert ids.is_our_order(_cid())
    assert not ids.is_our_order("web_abc123")
    assert not ids.is_our_order(str(uuid.uuid4()))
    assert not ids.is_our_order("tcr_" + "A" * 32)
    assert not ids.is_our_order("tcr_" + "a" * 31)
    assert not ids.is_our_order(12345)  # type: ignore[arg-type]


def test_position_id_is_32_hex_and_not_an_order_id() -> None:
    pid = ids.position_id("strat", "BTCUSDT", "sig-1")
    assert re.fullmatch(r"[0-9a-f]{32}", pid)
    assert not ids.is_our_order(pid)


@pytest.mark.parametrize(
    "strategy,symbol,signal",
    [("a:b", "BTCUSDT", "s"), ("strat", "btcusdt", "s"), ("strat", "BTCUSDT", "s:1"), ("", "BTCUSDT", "s")],
)
def test_ambiguous_or_invalid_components_rejected(strategy: str, symbol: str, signal: str) -> None:
    with pytest.raises(InvalidIdentifierError):
        ids.client_order_id(strategy, symbol, signal, ids.Leg.ENTRY, 0)


@pytest.mark.parametrize("attempt", [-1, 3, True, 1.0])
def test_attempt_bounds_and_type(attempt: object) -> None:
    with pytest.raises(InvalidIdentifierError):
        ids.client_order_id("strat", "BTCUSDT", "s", ids.Leg.ENTRY, attempt)  # type: ignore[arg-type]
