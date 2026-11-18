from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import pytest

from tcore.application.ports import BookTick, SignalSourcePort
from tcore.application.strategy import BreakoutSignalSource
from tcore.domain.errors import InvariantViolationError
from tcore.infrastructure.config import ConfigError
from tcore.presentation.settings import TESTNET_WS_URL, load_settings, read_env_file

ROOT = Path(__file__).resolve().parents[2]
ENV = {
    "BINANCE_API_KEY": "A" * 32,
    "BINANCE_API_SECRET": "B" * 32,
    "BINANCE_BASE_URL": "https://testnet.binance.vision/",
    "TCORE_DB_PATH": "./data/x.sqlite",
    "TCORE_STRATEGY_ID": "s1",
    "TCORE_SYMBOLS": "BTCUSDT,ETHUSDT",
}


def test_settings_from_config_maps_testnet_ws(tmp_path: Path) -> None:
    s = load_settings(ROOT / "config" / "params.example.json", None, {**ENV, "TCORE_RESERVED_BALANCES": "BTC=1, ETH=0.5"})
    assert s.rest_url == "https://testnet.binance.vision" and s.ws_url == TESTNET_WS_URL
    assert s.symbols == ("BTCUSDT", "ETHUSDT")
    assert s.reserved_balances == {"BTC": Decimal("1"), "ETH": Decimal("0.5")}
    assert "B" * 32 not in repr(s)  # secret never printed


@pytest.mark.parametrize("bad", ["BTC", "BTC=-1", "btc=1", "BTC=1,BTC=2", "BTC=x", "BTC=NaN"])
def test_reserved_balances_validation(bad: str) -> None:
    with pytest.raises(ConfigError):
        load_settings(ROOT / "config" / "params.example.json", None, {**ENV, "TCORE_RESERVED_BALANCES": bad})


def test_env_file_parsing_and_precedence(tmp_path: Path) -> None:
    f = tmp_path / ".env"
    f.write_text('# c\n\nexport TCORE_STRATEGY_ID="fromfile"\nTCORE_SYMBOLS=BTCUSDT\n')
    assert read_env_file(f) == {"TCORE_STRATEGY_ID": "fromfile", "TCORE_SYMBOLS": "BTCUSDT"}
    env = {k: v for k, v in ENV.items() if k != "TCORE_STRATEGY_ID"}
    assert load_settings(ROOT / "config" / "params.example.json", f, env).strategy_id == "fromfile"
    assert load_settings(ROOT / "config" / "params.example.json", f, ENV).strategy_id == "s1"  # real env wins
    bad = tmp_path / "bad.env"
    bad.write_text("NOEQUALS\n")
    with pytest.raises(ConfigError):
        read_env_file(bad)


def _tick(u: int, bid: str, ask: str) -> BookTick:
    return BookTick("BTCUSDT", u, Decimal(bid), Decimal("1"), Decimal(ask), Decimal("1"), 1)


def test_breakout_signal_is_deterministic_with_cooldown() -> None:
    src = BreakoutSignalSource(window=3, breakout_bps=Decimal("5"))
    assert isinstance(src, SignalSourcePort)
    flat = [_tick(i, "99.99", "100.00") for i in range(1, 4)]
    assert all(src.on_tick(t) is None for t in flat)
    assert src.on_tick(_tick(4, "100.03", "100.04")) is None  # +4 bps: below threshold
    sig = src.on_tick(_tick(5, "100.10", "100.11"))
    assert sig is not None and sig.signal_id == "brk-5" and sig.symbol == "BTCUSDT"
    assert src.on_tick(_tick(6, "101.00", "101.01")) is None  # cooldown: window must refill


def test_breakout_rejects_bad_config() -> None:
    with pytest.raises(InvariantViolationError):
        BreakoutSignalSource(window=1)
    with pytest.raises(InvariantViolationError):
        BreakoutSignalSource(breakout_bps=-1)  # type: ignore[arg-type]
