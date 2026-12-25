"""Risk covered: stale/unused counters and rate exhaustion before 429."""

from decimal import Decimal

import pytest

from tcore.infrastructure.rate_limit import (
    RateLimitBudget,
    limits_from_exchange_info,
    parse_order_counts,
    parse_retry_after_ms,
    parse_used_weight,
)

RATE_LIMITS = [
    {"rateLimitType": "REQUEST_WEIGHT", "interval": "MINUTE", "intervalNum": 1, "limit": 6000},
    {"rateLimitType": "ORDERS", "interval": "SECOND", "intervalNum": 10, "limit": 100},
    {"rateLimitType": "ORDERS", "interval": "DAY", "intervalNum": 1, "limit": 200000},
    {"rateLimitType": "RAW_REQUESTS", "interval": "MINUTE", "intervalNum": 5, "limit": 61000},
]


def test_parse_headers_case_insensitive_multi_window():
    headers = {
        "x-mbx-used-weight-1m": "5800",
        "X-MBX-USED-WEIGHT-1D": "12000",
        "X-MBX-ORDER-COUNT-10S": "95",
        "X-MBX-USED-WEIGHT-1H": "junk",
    }
    assert parse_used_weight(headers) == {"1M": 5800, "1D": 12000}
    assert parse_order_counts(headers) == {"10S": 95}


def test_limits_from_exchange_info():
    assert limits_from_exchange_info(RATE_LIMITS, "REQUEST_WEIGHT") == {"1M": 6000}
    assert limits_from_exchange_info(RATE_LIMITS, "ORDERS") == {"10S": 100, "1D": 200000}


def test_limits_reject_boolean_values():
    data = [{"rateLimitType": "REQUEST_WEIGHT", "interval": "MINUTE", "intervalNum": True, "limit": 1}]
    assert limits_from_exchange_info(data, "REQUEST_WEIGHT") == {}


def test_retry_after_seconds_rounds_up_and_clamps():
    assert parse_retry_after_ms(None) == 60_000
    assert parse_retry_after_ms("120") == 120_000
    assert parse_retry_after_ms("0.0001") == 1
    assert parse_retry_after_ms("abc") == 60_000
    assert parse_retry_after_ms("-5") == 60_000
    assert parse_retry_after_ms("999999999") == 86_400_000


def test_proactive_weight_degrade_before_429():
    budget = RateLimitBudget(weight_limits={"1M": 6000})
    budget.observe_headers({"X-MBX-USED-WEIGHT-1M": "4799"}, 1000)
    assert budget.over_threshold(1000) == ()
    assert budget.should_degrade(1000) is False
    budget.observe_headers({"X-MBX-USED-WEIGHT-1M": "5800"}, 2000)
    assert budget.over_threshold(2000) == ("1M",)
    assert budget.should_degrade(2000) is True


def test_proactive_order_count_degrade_before_429():
    budget = RateLimitBudget(order_limits={"10S": 100})
    budget.observe_headers({"X-MBX-ORDER-COUNT-10S": "85"}, 1000)
    assert budget.order_over_threshold(1000) == ("10S",)
    assert budget.should_degrade(1000) is True


def test_observed_counter_expires_conservatively_after_full_window():
    budget = RateLimitBudget(weight_limits={"1M": 6000})
    budget.observe_headers({"X-MBX-USED-WEIGHT-1M": "5800"}, 1000)
    assert budget.should_degrade(1000) is True
    assert budget.should_degrade(60_999) is True
    assert budget.should_degrade(61_000) is False


def test_pause_uses_monotonic_deadline_and_keeps_longer_existing_pause():
    budget = RateLimitBudget(weight_limits={})
    budget.note_rate_limit(now_monotonic_ms=1000, retry_after_ms=5000)
    budget.note_rate_limit(now_monotonic_ms=2000, retry_after_ms=1000)
    assert budget.pause_remaining_ms(4000) == 2000
    assert budget.is_paused(5999) is True
    assert budget.is_paused(6000) is False


def test_utilization_is_decimal():
    budget = RateLimitBudget(weight_limits={"1M": 6000})
    budget.observe_headers({"X-MBX-USED-WEIGHT-1M": "3000"}, 1000)
    assert budget.weight_utilization(1000)["1M"] == Decimal("0.5")


def test_invalid_monotonic_values_rejected():
    budget = RateLimitBudget(weight_limits={})
    with pytest.raises(TypeError):
        budget.note_rate_limit(True, 1000)
    with pytest.raises(ValueError):
        budget.note_rate_limit(1000, -1)


def test_counter_rejects_monotonic_clock_reversal():
    budget = RateLimitBudget(weight_limits={"1M": 6000})
    budget.observe_headers({"X-MBX-USED-WEIGHT-1M": "5800"}, 2000)
    with pytest.raises(ValueError, match="moved backwards"):
        budget.should_degrade(1999)


def test_monotonic_reversal_is_rejected_even_when_pause_is_active():
    budget = RateLimitBudget(weight_limits={})
    budget.note_rate_limit(now_monotonic_ms=2000, retry_after_ms=5000)
    with pytest.raises(ValueError, match="moved backwards"):
        budget.should_degrade(1999)
