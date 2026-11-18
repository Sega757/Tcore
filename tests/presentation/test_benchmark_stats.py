from __future__ import annotations

import pytest

from tcore.presentation.benchmark import histogram, percentiles


def test_nearest_rank_percentiles() -> None:
    p = percentiles([i * 1000 for i in range(1, 101)])  # 1..100 us
    assert (p.n, p.p50_us, p.p95_us, p.p99_us, p.max_us, p.min_us) == (100, 50, 95, 99, 100, 1)


def test_single_sample_and_empty() -> None:
    assert percentiles([5000]).p99_us == 5
    with pytest.raises(ValueError):
        percentiles([])


def test_histogram_counts_every_sample() -> None:
    samples = [10_000, 60_000, 300_000, 2_000_000, 500_000_000]
    rows = histogram(samples)
    assert sum(c for _, c in rows) == len(samples)
    assert rows[-1][1] == 1  # 500 ms lands in the open-ended bucket
