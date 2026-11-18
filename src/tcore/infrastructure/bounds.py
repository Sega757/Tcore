"""Hardware envelopes and strategy parameter validation (Pydantic v2, Decimal only).

Every rejection surfaces as HardwareRejectError (a ValueError whose message starts
with "HARDWARE_REJECT:"), including unknown fields and missing fields, when parsed
through parse_param_bounds / parse_param_proposal.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from decimal import Decimal, InvalidOperation
from types import MappingProxyType
from typing import Any

from pydantic import BaseModel, ConfigDict, ValidationError, ValidationInfo, field_validator

from tcore.application.errors import ParamRejectedError
from tcore.application.ports import RiskParams

# Absolute limits. A config or AI proposal outside these is never accepted.
HARD_ENVELOPES: Mapping[str, tuple[Decimal, Decimal]] = MappingProxyType(
    {
        "max_order_notional": (Decimal("5"), Decimal("1000")),  # quote asset (USDT), testnet scale
        "stop_loss_pct": (Decimal("0.1"), Decimal("10")),
        "take_profit_pct": (Decimal("0.1"), Decimal("20")),
        "max_slippage_bps": (Decimal("1"), Decimal("100")),
        "max_tick_age_ms": (Decimal("100"), Decimal("5000")),
    }
)
INTEGRAL_FIELDS = frozenset({"max_tick_age_ms"})


class HardwareRejectError(ValueError):
    code = "HARDWARE_REJECT"

    def __init__(self, reason: str) -> None:
        super().__init__(f"HARDWARE_REJECT: {reason}")
        self.reason = reason


def to_strict_decimal(name: str, value: Any) -> Decimal:
    """Accept Decimal, int or numeric str. Reject bool, float, NaN, +-Infinity."""
    if isinstance(value, bool):
        raise HardwareRejectError(f"{name}: bool is not a number")
    if isinstance(value, float):
        raise HardwareRejectError(f"{name}: float is forbidden, use Decimal or string")
    if isinstance(value, Decimal):
        result = value
    elif isinstance(value, int):
        result = Decimal(value)
    elif isinstance(value, str):
        try:
            result = Decimal(value.strip())
        except InvalidOperation as exc:
            raise HardwareRejectError(f"{name}: {value!r} is not a decimal") from exc
    else:
        raise HardwareRejectError(f"{name}: unsupported type {type(value).__name__}")
    if not result.is_finite():
        raise HardwareRejectError(f"{name}: non-finite value {result}")
    if name in INTEGRAL_FIELDS and result != result.to_integral_value():
        raise HardwareRejectError(f"{name}: must be integral, got {result}")
    return result


def check_envelope(name: str, value: Decimal) -> Decimal:
    if name not in HARD_ENVELOPES:
        raise HardwareRejectError(f"{name}: no hardware envelope defined")
    low, high = HARD_ENVELOPES[name]
    if not low <= value <= high:
        raise HardwareRejectError(f"{name}={value} outside envelope [{low}, {high}]")
    return value


def _summarize(exc: ValidationError) -> str:
    parts = []
    for err in exc.errors(include_input=False, include_url=False):
        loc = ".".join(str(x) for x in err["loc"]) or "<root>"
        msg = str(err["msg"]).removeprefix("Value error, ").removeprefix("HARDWARE_REJECT: ")
        parts.append(msg if msg.startswith(f"{loc}") else f"{loc}: {msg}")
    return "; ".join(parts)


def _field_name(info: ValidationInfo) -> str:
    if info.field_name is None:
        raise HardwareRejectError("validator called without a field name")
    return info.field_name


class ParamBounds(BaseModel):
    """Operational ranges (low, high) for each parameter; must sit inside HARD_ENVELOPES."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    max_order_notional: tuple[Decimal, Decimal]
    stop_loss_pct: tuple[Decimal, Decimal]
    take_profit_pct: tuple[Decimal, Decimal]
    max_slippage_bps: tuple[Decimal, Decimal]
    max_tick_age_ms: tuple[Decimal, Decimal]

    @field_validator("*", mode="before")
    @classmethod
    def _validate_range(cls, value: Any, info: ValidationInfo) -> tuple[Decimal, Decimal]:
        name = _field_name(info)
        if not isinstance(value, (tuple, list)) or len(value) != 2:
            raise HardwareRejectError(f"{name}: expected [low, high]")
        low = check_envelope(name, to_strict_decimal(name, value[0]))
        high = check_envelope(name, to_strict_decimal(name, value[1]))
        if low > high:
            raise HardwareRejectError(f"{name}: low {low} > high {high}")
        return (low, high)


class ParamProposal(BaseModel):
    """Concrete parameter values (from config, strategy or AI). Must fit bounds and envelopes."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    max_order_notional: Decimal
    stop_loss_pct: Decimal
    take_profit_pct: Decimal
    max_slippage_bps: Decimal
    max_tick_age_ms: Decimal

    @field_validator("*", mode="before")
    @classmethod
    def _validate_value(cls, value: Any, info: ValidationInfo) -> Decimal:
        name = _field_name(info)
        return check_envelope(name, to_strict_decimal(name, value))

    def validate_against_bounds(self, bounds: ParamBounds) -> None:
        for name in HARD_ENVELOPES:
            value: Decimal = getattr(self, name)
            low, high = getattr(bounds, name)
            if not low <= value <= high:
                raise HardwareRejectError(f"{name}={value} outside bounds [{low}, {high}]")

    def canonical_json(self) -> str:
        data = {name: str(getattr(self, name)) for name in HARD_ENVELOPES}
        return json.dumps(data, sort_keys=True, separators=(",", ":"))


def parse_param_bounds(data: Mapping[str, Any]) -> ParamBounds:
    try:
        return ParamBounds.model_validate(dict(data))
    except ValidationError as exc:
        raise HardwareRejectError(_summarize(exc)) from exc


def parse_param_proposal(data: Mapping[str, Any], bounds: ParamBounds | None = None) -> ParamProposal:
    try:
        proposal = ParamProposal.model_validate(dict(data))
    except ValidationError as exc:
        raise HardwareRejectError(_summarize(exc)) from exc
    if bounds is not None:
        proposal.validate_against_bounds(bounds)
    return proposal


def to_risk_params(proposal: ParamProposal) -> RiskParams:
    return RiskParams(**{name: getattr(proposal, name) for name in HARD_ENVELOPES})


class PydanticParamGate:
    """ParamGatePort adapter: Pydantic validation + bounds; maps to ParamRejectedError."""

    def __init__(self, bounds: ParamBounds) -> None:
        self._bounds = bounds

    def check(self, raw: Mapping[str, Any]) -> RiskParams:
        try:
            proposal = parse_param_proposal(raw, self._bounds)
        except HardwareRejectError as exc:
            raise ParamRejectedError(exc.reason) from exc
        return to_risk_params(proposal)
