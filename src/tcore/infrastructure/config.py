"""Application config: environment (secrets, paths) + JSON params file. Fail-fast at startup.

JSON numbers are parsed as Decimal (parse_float=Decimal), so no float ever enters bounds.
Only the Binance Spot Testnet base URL is allowed (ADR-0 A1: paper/testnet only).
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from decimal import Decimal
from pathlib import Path
from typing import Any

from pydantic import BaseModel, ConfigDict, SecretStr, ValidationError, field_validator, model_validator

from tcore.application.account_risk import RiskLimits, parse_account_risk_limits
from tcore.infrastructure.bounds import ParamBounds, ParamProposal

ALLOWED_BASE_URLS = frozenset({"https://testnet.binance.vision"})
REQUIRED_ENV = (
    "BINANCE_API_KEY",
    "BINANCE_API_SECRET",
    "BINANCE_BASE_URL",
    "TCORE_DB_PATH",
    "TCORE_STRATEGY_ID",
    "TCORE_SYMBOLS",
)
_TOKEN_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
_SYMBOL_RE = re.compile(r"^[A-Z0-9]{2,20}$")
_KEY_RE = re.compile(r"^[A-Za-z0-9]{16,128}$")
_ASSET_RE = re.compile(r"^[A-Z0-9]{2,10}$")
OPTIONAL_ENV = ("TCORE_RESERVED_BALANCES",)


class ConfigError(Exception):
    code = "CONFIG_INVALID"

    def __init__(self, message: str) -> None:
        super().__init__(f"{self.code}: {message}")


class AppConfig(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, arbitrary_types_allowed=True)

    binance_base_url: str
    binance_api_key: SecretStr
    binance_api_secret: SecretStr
    db_path: Path
    strategy_id: str
    symbols: tuple[str, ...]
    bounds: ParamBounds
    params: ParamProposal
    reserved_balances: dict[str, Decimal] = {}
    # TCORE-AUD-1.1: account-level money limits. Required, no defaults: the operator
    # must state them explicitly, envelopes are enforced by parse_account_risk_limits.
    account_risk: RiskLimits

    @field_validator("account_risk", mode="before")
    @classmethod
    def _account_risk(cls, v: Any) -> RiskLimits:
        if isinstance(v, RiskLimits):
            return v
        return parse_account_risk_limits(v)

    @field_validator("binance_base_url")
    @classmethod
    def _testnet_only(cls, v: str) -> str:
        url = v.rstrip("/")
        if url not in ALLOWED_BASE_URLS:
            raise ValueError(f"base url not allowed (testnet only): {url}")
        return url

    @field_validator("binance_api_key", "binance_api_secret")
    @classmethod
    def _key_format(cls, v: SecretStr) -> SecretStr:
        if not _KEY_RE.fullmatch(v.get_secret_value()):
            raise ValueError("must be 16-128 alphanumeric characters")
        return v

    @field_validator("strategy_id")
    @classmethod
    def _strategy(cls, v: str) -> str:
        if not _TOKEN_RE.fullmatch(v):
            raise ValueError(f"must match {_TOKEN_RE.pattern}")
        return v

    @field_validator("symbols", mode="before")
    @classmethod
    def _symbols(cls, v: Any) -> tuple[str, ...]:
        if isinstance(v, str):
            v = [s.strip() for s in v.split(",") if s.strip()]
        items = tuple(v)
        if not items:
            raise ValueError("at least one symbol required")
        for s in items:
            if not _SYMBOL_RE.fullmatch(s):
                raise ValueError(f"invalid symbol {s!r}")
        if len(set(items)) != len(items):
            raise ValueError("duplicate symbols")
        return items

    @field_validator("reserved_balances", mode="before")
    @classmethod
    def _reserved(cls, v: Any) -> dict[str, Decimal]:
        """'BTC=1.0,ETH=0.5' -> {'BTC': Decimal('1.0'), ...}: holdings that are not the strategy's."""
        if v is None or v == "":
            return {}
        if isinstance(v, str):
            pairs = [p.strip() for p in v.split(",") if p.strip()]
            out: dict[str, Decimal] = {}
            for pair in pairs:
                asset, sep, amount = pair.partition("=")
                asset = asset.strip()
                if not sep or not _ASSET_RE.fullmatch(asset):
                    raise ValueError(f"invalid reserved balance entry {pair!r} (expected ASSET=AMOUNT)")
                if asset in out:
                    raise ValueError(f"duplicate reserved asset {asset}")
                try:
                    value = Decimal(amount.strip())
                except ArithmeticError as exc:
                    raise ValueError(f"invalid amount for {asset}") from exc
                if not value.is_finite() or value < 0:
                    raise ValueError(f"reserved amount for {asset} must be finite and >= 0")
                out[asset] = value
            return out
        if isinstance(v, dict):
            return v
        raise ValueError("reserved_balances must be a string or mapping")

    @model_validator(mode="after")
    def _params_inside_bounds(self) -> AppConfig:
        self.params.validate_against_bounds(self.bounds)
        return self


def _summarize(exc: ValidationError) -> str:
    return "; ".join(
        f"{'.'.join(str(x) for x in e['loc']) or '<root>'}: {e['msg']}"
        for e in exc.errors(include_input=False, include_url=False)
    )


def load_config(environ: Mapping[str, str], params_path: Path) -> AppConfig:
    missing = [name for name in REQUIRED_ENV if not environ.get(name)]
    if missing:
        raise ConfigError(f"missing environment variables: {', '.join(missing)}")
    try:
        params_doc = json.loads(Path(params_path).read_text(encoding="utf-8"), parse_float=Decimal)
    except FileNotFoundError as exc:
        raise ConfigError(f"params file not found: {params_path}") from exc
    except json.JSONDecodeError as exc:
        raise ConfigError(f"params file is not valid JSON: {exc.msg} (line {exc.lineno})") from exc
    if not isinstance(params_doc, dict) or not {"bounds", "params"} <= set(params_doc):
        raise ConfigError('params file must be an object with "bounds" and "params" (and optional "account_risk")')
    if "account_risk" not in params_doc:
        raise ConfigError('params file is missing the required "account_risk" block (max exposure / daily loss / positions)')
    try:
        return AppConfig.model_validate(
            {
                "binance_base_url": environ["BINANCE_BASE_URL"],
                "binance_api_key": environ["BINANCE_API_KEY"],
                "binance_api_secret": environ["BINANCE_API_SECRET"],
                "db_path": environ["TCORE_DB_PATH"],
                "strategy_id": environ["TCORE_STRATEGY_ID"],
                "symbols": environ["TCORE_SYMBOLS"],
                "bounds": params_doc["bounds"],
                "params": params_doc["params"],
                "reserved_balances": environ.get("TCORE_RESERVED_BALANCES", ""),
                "account_risk": params_doc["account_risk"],
            }
        )
    except ValidationError as exc:
        raise ConfigError(_summarize(exc)) from exc
