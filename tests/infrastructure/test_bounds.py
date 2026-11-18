"""Risk: a bad config or AI proposal (NaN, Inf, bool, float, unknown field, out of envelope)
reaching the trading core."""

from __future__ import annotations

import json
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError

from tcore.application.errors import ParamRejectedError
from tcore.application.ports import ParamGatePort, RiskParams
from tcore.infrastructure.bounds import (
    HARD_ENVELOPES,
    INTEGRAL_FIELDS,
    HardwareRejectError,
    ParamBounds,
    ParamProposal,
    PydanticParamGate,
    parse_param_bounds,
    parse_param_proposal,
    to_strict_decimal,
)

BOUNDS: dict[str, Any] = {
    "max_order_notional": ["10", "50"],
    "stop_loss_pct": ["0.5", "3"],
    "take_profit_pct": ["0.5", "6"],
    "max_slippage_bps": ["5", "30"],
    "max_tick_age_ms": ["500", "1500"],
}
PARAMS: dict[str, Any] = {
    "max_order_notional": "20",
    "stop_loss_pct": "1.5",
    "take_profit_pct": Decimal("3"),
    "max_slippage_bps": 10,
    "max_tick_age_ms": "1000",
}


def test_valid_bounds_and_params() -> None:
    b = parse_param_bounds(BOUNDS)
    p = parse_param_proposal(PARAMS, b)
    assert b.stop_loss_pct == (Decimal("0.5"), Decimal("3"))
    assert p.max_slippage_bps == Decimal("10")
    assert all(isinstance(getattr(p, n), Decimal) for n in HARD_ENVELOPES)


@pytest.mark.parametrize("bad", ["NaN", "nan", "Infinity", "-Infinity", "inf", Decimal("NaN"), Decimal("Infinity")])
def test_non_finite_rejected(bad: Any) -> None:
    with pytest.raises(HardwareRejectError, match="HARDWARE_REJECT"):
        parse_param_proposal({**PARAMS, "stop_loss_pct": bad})
    with pytest.raises(HardwareRejectError, match="HARDWARE_REJECT"):
        parse_param_bounds({**BOUNDS, "stop_loss_pct": ["0.5", bad]})


@pytest.mark.parametrize("bad", [True, False, 1.5, None, [1], "abc", ""])
def test_bool_float_and_garbage_rejected(bad: Any) -> None:
    with pytest.raises(HardwareRejectError, match="HARDWARE_REJECT"):
        parse_param_proposal({**PARAMS, "max_order_notional": bad})


def test_unknown_field_rejected_as_hardware_reject() -> None:
    with pytest.raises(HardwareRejectError, match=r"HARDWARE_REJECT.*injected"):
        parse_param_proposal({**PARAMS, "injected": "1"})
    with pytest.raises(HardwareRejectError, match="HARDWARE_REJECT"):
        parse_param_bounds({**BOUNDS, "leverage": ["1", "10"]})


def test_missing_field_rejected() -> None:
    data = dict(PARAMS)
    del data["stop_loss_pct"]
    with pytest.raises(HardwareRejectError, match="stop_loss_pct"):
        parse_param_proposal(data)


@pytest.mark.parametrize("name", list(HARD_ENVELOPES))
def test_each_envelope_enforced_on_both_sides(name: str) -> None:
    low, high = HARD_ENVELOPES[name]
    below = low - (1 if name in INTEGRAL_FIELDS else Decimal("0.01"))
    above = high + 1
    for value in (str(below), str(above)):
        with pytest.raises(HardwareRejectError, match="outside envelope"):
            parse_param_proposal({**PARAMS, name: value})
    with pytest.raises(HardwareRejectError, match="outside envelope"):
        parse_param_bounds({**BOUNDS, name: [str(low), str(above)]})


def test_envelope_edges_accepted() -> None:
    edge = {n: [str(lo), str(hi)] for n, (lo, hi) in HARD_ENVELOPES.items()}
    assert parse_param_bounds(edge).max_tick_age_ms == (Decimal("100"), Decimal("5000"))


def test_bounds_low_above_high_rejected() -> None:
    with pytest.raises(HardwareRejectError, match="low"):
        parse_param_bounds({**BOUNDS, "stop_loss_pct": ["3", "0.5"]})


@pytest.mark.parametrize("bad", ["5", ["1"], ["1", "2", "3"], {"low": "1", "high": "2"}])
def test_bounds_shape_rejected(bad: Any) -> None:
    with pytest.raises(HardwareRejectError):
        parse_param_bounds({**BOUNDS, "stop_loss_pct": bad})


def test_integral_field_rejects_fraction() -> None:
    with pytest.raises(HardwareRejectError, match="integral"):
        parse_param_proposal({**PARAMS, "max_tick_age_ms": "1000.5"})


def test_proposal_inside_envelope_but_outside_bounds_rejected() -> None:
    b = parse_param_bounds(BOUNDS)
    with pytest.raises(HardwareRejectError, match="outside bounds"):
        parse_param_proposal({**PARAMS, "stop_loss_pct": "5"}, b)  # envelope ok (<=10), bounds max 3


def test_models_are_frozen() -> None:
    p = parse_param_proposal(PARAMS)
    with pytest.raises(ValidationError):
        p.stop_loss_pct = Decimal("2")  # type: ignore[misc]


def test_direct_model_validation_also_rejects() -> None:
    with pytest.raises(ValidationError, match="HARDWARE_REJECT"):
        ParamProposal.model_validate({**PARAMS, "stop_loss_pct": "NaN"})
    with pytest.raises(ValidationError):
        ParamBounds.model_validate({**BOUNDS, "extra": ["1", "2"]})


def test_canonical_json_is_stable_and_float_free() -> None:
    a = parse_param_proposal(PARAMS).canonical_json()
    b = parse_param_proposal(dict(reversed(list(PARAMS.items())))).canonical_json()
    assert a == b
    assert '"stop_loss_pct":"1.5"' in a


def test_to_strict_decimal_accepts_int_and_str() -> None:
    assert to_strict_decimal("max_order_notional", 7) == Decimal("7")
    assert to_strict_decimal("max_order_notional", " 7.25 ") == Decimal("7.25")


def test_pydantic_param_gate_maps_to_application_types() -> None:
    raw = json.loads(Path("config/params.example.json").read_text(), parse_float=Decimal)
    gate = PydanticParamGate(parse_param_bounds(raw["bounds"]))
    assert isinstance(gate, ParamGatePort)
    params = gate.check(raw["params"])
    assert isinstance(params, RiskParams)
    bad = dict(raw["params"], max_order_notional="1000000")
    with pytest.raises(ParamRejectedError):
        gate.check(bad)
