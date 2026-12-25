"""RuntimeSettings: everything the runtime needs, built from AppConfig (production) or directly (tests/sim)."""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from decimal import Decimal
from pathlib import Path
from typing import Any

from tcore.application.account_risk import RiskLimits
from tcore.infrastructure.bounds import ParamBounds, ParamProposal
from tcore.infrastructure.config import AppConfig, ConfigError, load_config

TESTNET_WS_URL = "wss://stream.testnet.binance.vision"
WS_URL_FOR_REST = {"https://testnet.binance.vision": TESTNET_WS_URL}


@dataclass(frozen=True)
class RuntimeSettings:
    rest_url: str
    ws_url: str
    api_key: str
    api_secret: str = field(repr=False)
    db_path: Path
    strategy_id: str
    symbols: tuple[str, ...]
    bounds: ParamBounds
    params: ParamProposal
    sync_interval_ms: int = 2000
    ws_read_timeout_s: float = 5.0
    http_timeout_s: float = 5.0
    reconnect_base_ms: int = 500
    reconnect_max_ms: int = 30_000
    shutdown_grace_s: float = 30.0
    breakout_window: int = 20
    breakout_bps: Decimal = Decimal("5")
    reserved_balances: dict[str, Decimal] = field(default_factory=dict)
    account_risk: RiskLimits | None = None

    def __post_init__(self) -> None:
        if self.sync_interval_ms < 50 or self.reconnect_base_ms < 1 or self.reconnect_max_ms < self.reconnect_base_ms:
            raise ValueError("invalid loop timing settings")
        if self.ws_read_timeout_s <= 0 or self.http_timeout_s <= 0 or self.shutdown_grace_s <= 0:
            raise ValueError("timeouts must be positive")
        if not self.symbols:
            raise ValueError("at least one symbol required")

    def risk_limits_or_fail(self) -> RiskLimits:
        """Account-risk limits are mandatory for the trading runtime (fail-closed)."""
        if self.account_risk is None:
            raise ValueError("runtime settings carry no account_risk limits")
        return self.account_risk

    @classmethod
    def from_config(cls, cfg: AppConfig, **overrides: Any) -> RuntimeSettings:
        ws = WS_URL_FOR_REST.get(cfg.binance_base_url)
        if ws is None:
            raise ConfigError(f"no websocket endpoint known for {cfg.binance_base_url}")
        base = cls(
            rest_url=cfg.binance_base_url,
            ws_url=ws,
            api_key=cfg.binance_api_key.get_secret_value(),
            api_secret=cfg.binance_api_secret.get_secret_value(),
            db_path=cfg.db_path,
            strategy_id=cfg.strategy_id,
            symbols=cfg.symbols,
            bounds=cfg.bounds,
            params=cfg.params,
            reserved_balances=dict(cfg.reserved_balances),
            account_risk=cfg.account_risk,
        )
        return replace(base, **overrides) if overrides else base


def read_env_file(path: Path) -> dict[str, str]:
    """Minimal KEY=VALUE parser (comments, blank lines, optional quotes). No shell expansion."""
    out: dict[str, str] = {}
    for n, line in enumerate(Path(path).read_text(encoding="utf-8").splitlines(), 1):
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export ") :].strip()
        key, sep, value = line.partition("=")
        if not sep or not key.strip():
            raise ConfigError(f"{path}:{n}: expected KEY=VALUE")
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
            value = value[1:-1]
        out[key.strip()] = value
    return out


def load_settings(params_path: Path, env_file: Path | None, environ: Mapping[str, str] | None = None) -> RuntimeSettings:
    """Process environment wins over the env file (so systemd/CI can override)."""
    env: dict[str, str] = {}
    if env_file is not None:
        env.update(read_env_file(env_file))
    env.update({k: v for k, v in (environ if environ is not None else os.environ).items() if v})
    return RuntimeSettings.from_config(load_config(env, params_path))
