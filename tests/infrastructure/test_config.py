"""Risk: real-money endpoint, leaked secrets, float in params, missing env at runtime."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from tcore.infrastructure.config import ConfigError, load_config

KEY = "A" * 64
SECRET = "b" * 64
ENV = {
    "BINANCE_API_KEY": KEY,
    "BINANCE_API_SECRET": SECRET,
    "BINANCE_BASE_URL": "https://testnet.binance.vision",
    "TCORE_DB_PATH": "./data/tcore.sqlite",
    "TCORE_STRATEGY_ID": "moonstrike",
    "TCORE_SYMBOLS": "BTCUSDT, ETHUSDT",
}
EXAMPLE = Path(__file__).parents[2] / "config" / "params.example.json"


def test_example_config_loads(tmp_path: Path) -> None:
    cfg = load_config(ENV, EXAMPLE)
    assert cfg.symbols == ("BTCUSDT", "ETHUSDT")
    assert cfg.binance_base_url == "https://testnet.binance.vision"


def test_secrets_never_rendered() -> None:
    cfg = load_config(ENV, EXAMPLE)
    for text in (str(cfg), repr(cfg), cfg.model_dump_json()):
        assert KEY not in text and SECRET not in text
    assert cfg.binance_api_secret.get_secret_value() == SECRET


@pytest.mark.parametrize("url", ["https://api.binance.com", "http://testnet.binance.vision", "https://evil.example"])
def test_only_testnet_allowed(url: str) -> None:
    with pytest.raises(ConfigError, match="testnet only"):
        load_config({**ENV, "BINANCE_BASE_URL": url}, EXAMPLE)


def test_missing_env_listed_without_values() -> None:
    env = {k: v for k, v in ENV.items() if k != "BINANCE_API_SECRET"}
    with pytest.raises(ConfigError, match="BINANCE_API_SECRET"):
        load_config(env, EXAMPLE)


def test_error_messages_do_not_leak_key() -> None:
    with pytest.raises(ConfigError) as exc:
        load_config({**ENV, "BINANCE_API_KEY": "short!"}, EXAMPLE)
    assert "short!" not in str(exc.value)


def test_json_float_is_parsed_as_decimal(tmp_path: Path) -> None:
    doc = json.loads(EXAMPLE.read_text())
    doc["params"]["stop_loss_pct"] = 1.5  # bare JSON number
    path = tmp_path / "p.json"
    path.write_text(json.dumps(doc))
    assert str(load_config(ENV, path).params.stop_loss_pct) == "1.5"


def test_params_outside_bounds_fail_fast(tmp_path: Path) -> None:
    doc = json.loads(EXAMPLE.read_text())
    doc["params"]["stop_loss_pct"] = "5"
    path = tmp_path / "p.json"
    path.write_text(json.dumps(doc))
    with pytest.raises(ConfigError, match="HARDWARE_REJECT"):
        load_config(ENV, path)


@pytest.mark.parametrize("content", ["{not json", '{"bounds": {}}', "[]"])
def test_bad_params_file(tmp_path: Path, content: str) -> None:
    path = tmp_path / "p.json"
    path.write_text(content)
    with pytest.raises(ConfigError):
        load_config(ENV, path)


@pytest.mark.parametrize("symbols", ["", "btcusdt", "BTCUSDT,BTCUSDT"])
def test_bad_symbols(symbols: str) -> None:
    with pytest.raises(ConfigError):
        load_config({**ENV, "TCORE_SYMBOLS": symbols}, EXAMPLE)
