"""Risk covered: a wall-clock step must never mask tick staleness."""

import pytest

from tcore.domain.timing import age_ms, is_stale, utc_day_start_ms


def test_age_uses_monotonic_readings():
    assert age_ms(11_500, 10_000) == 1_500


def test_stale_tick_stays_stale_across_wall_clock_step():
    # Wall clock jumped backward; monotonic time advanced as expected.
    assert is_stale(11_500, 10_000, 1_000) is True


def test_staleness_boundary_is_strictly_greater():
    assert is_stale(11_000, 10_000, 1_000) is False
    assert is_stale(11_001, 10_000, 1_000) is True


def test_monotonic_time_reversal_is_rejected_not_clamped():
    with pytest.raises(ValueError, match="moved backwards"):
        age_ms(9_999, 10_000)


def test_float_and_bool_readings_rejected():
    with pytest.raises(TypeError):
        age_ms(1.5, 10_000)
    with pytest.raises(TypeError):
        age_ms(True, 10_000)


def test_negative_readings_rejected():
    with pytest.raises(ValueError):
        age_ms(-1, 0)


def test_utc_day_start():
    day = 86_400_000
    assert utc_day_start_ms(20_000 * day + 12_345) == 20_000 * day
    assert utc_day_start_ms(0) == 0
    assert utc_day_start_ms(day - 1) == 0
