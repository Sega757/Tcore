from __future__ import annotations

import json
from pathlib import Path

import pytest

from tcore.presentation import cli
from tcore.presentation.runner import ExitCode

ROOT = Path(__file__).resolve().parents[2]
PARAMS = ROOT / "config" / "params.example.json"


def test_help_lists_all_commands(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as e:
        cli.main(["--help"])
    assert e.value.code == 0
    out = capsys.readouterr().out
    for cmd in ("run", "reconcile", "benchmark-s2", "smoke-testnet"):
        assert cmd in out


def test_missing_environment_is_config_error(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    for k in ("BINANCE_API_KEY", "BINANCE_API_SECRET", "BINANCE_BASE_URL", "TCORE_DB_PATH", "TCORE_STRATEGY_ID", "TCORE_SYMBOLS"):
        monkeypatch.delenv(k, raising=False)
    assert cli.main(["run", "--config", str(PARAMS)]) == ExitCode.CONFIG
    assert "missing environment variables" in capsys.readouterr().err


def test_non_testnet_url_rejected_from_env_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    for k in ("BINANCE_API_KEY", "BINANCE_API_SECRET", "BINANCE_BASE_URL", "TCORE_DB_PATH", "TCORE_STRATEGY_ID", "TCORE_SYMBOLS"):
        monkeypatch.delenv(k, raising=False)
    env = tmp_path / ".env"
    env.write_text(
        "# prod must never be reachable\n"
        "BINANCE_API_KEY=" + "A" * 32 + "\nBINANCE_API_SECRET=" + "B" * 32 + "\n"
        'BINANCE_BASE_URL="https://api.binance.com"\nTCORE_DB_PATH=./x.sqlite\nTCORE_STRATEGY_ID=s1\nTCORE_SYMBOLS=BTCUSDT\n'
    )
    assert cli.main(["reconcile", "--config", str(PARAMS), "--env-file", str(env), "--show"]) == ExitCode.CONFIG
    assert "testnet only" in capsys.readouterr().err


def test_resolve_requires_action(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.setenv("BINANCE_API_KEY", "A" * 32)
    monkeypatch.setenv("BINANCE_API_SECRET", "B" * 32)
    monkeypatch.setenv("BINANCE_BASE_URL", "https://testnet.binance.vision")
    monkeypatch.setenv("TCORE_DB_PATH", str(tmp_path / "x.sqlite"))
    monkeypatch.setenv("TCORE_STRATEGY_ID", "s1")
    monkeypatch.setenv("TCORE_SYMBOLS", "BTCUSDT")
    assert cli.main(["reconcile", "--config", str(PARAMS), "--resolve", "abc"]) == ExitCode.USAGE
    assert "--action" in capsys.readouterr().err


def test_reconcile_requires_mode() -> None:
    with pytest.raises(SystemExit) as e:
        cli.main(["reconcile", "--config", str(PARAMS)])
    assert e.value.code == 2


def test_benchmark_command_end_to_end(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    db = tmp_path / "bench" / "s2.sqlite"
    assert cli.main(["benchmark-s2", "--iterations", "15", "--warmup", "2", "--db-path", str(db)]) == ExitCode.OK
    out = capsys.readouterr().out
    assert "(a) fsync commit" in out and "(b) hot path" in out and "p99" in out
    assert db.exists()
    # never overwrites an existing database
    assert cli.main(["benchmark-s2", "--iterations", "5", "--db-path", str(db)]) == ExitCode.USAGE


def test_benchmark_json(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert (
        cli.main(["benchmark-s2", "--iterations", "10", "--warmup", "0", "--db-path", str(tmp_path / "j.sqlite"), "--json"]) == 0
    )
    data = json.loads(capsys.readouterr().out)
    assert data["fsync"]["n"] == 10 and data["hot_path"]["n"] == 10
    assert data["fsync"]["p50_us"] <= data["fsync"]["p99_us"] <= data["fsync"]["max_us"]


def test_benchmark_rejects_bad_iterations(tmp_path: Path) -> None:
    assert cli.main(["benchmark-s2", "--iterations", "0", "--db-path", str(tmp_path / "z.sqlite")]) == ExitCode.USAGE
