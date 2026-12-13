"""Medición de uso, solapamiento y sondeos. Las muestras son exclusivamente unitarias."""

import pytest
from pe.axiz.data_engineering.observability.capacity import (
    SlotUse,
    max_observation_gap,
    measure_heavy,
    measure_pool,
)


def test_distinct_limits_at_seventy_percent():
    jobs = [SlotUse(-3, -2, 3), SlotUse(4, 6, 12)]
    stats = measure_heavy(jobs, [0, 2, 2, 10])
    assert stats.occupancy == 0.70 and stats.p95 == 2
    assert stats.within_budget("control_plane")
    assert not stats.within_budget("heavy_compute")
    assert measure_heavy(jobs, [0, 2, 9]).within_budget("heavy_compute")


def test_real_parallelism_and_exclusion():
    jobs = [SlotUse(0, 1, 6), SlotUse(1, 2, 7)]
    assert measure_pool(jobs, 0, 10, 2).peak == 2
    assert measure_pool(jobs, 0, 10, 2).occupancy == 0.5
    with pytest.raises(ValueError, match="solapamiento"):
        measure_pool(jobs, 0, 10, 1)


def test_nearest_rank():
    jobs = [SlotUse(i * 2 - i, 2 * i, 2 * i + 1) for i in range(1, 101)]
    stats = measure_pool(jobs, 0, 202, 1)
    assert (stats.p95, stats.p99) == (95, 99)


def test_monitored_gap_includes_edges():
    assert max_observation_gap([-1000, -90, 60, 140, 180, 999], 0, 180) == 150
    assert max_observation_gap([-89, 60, 140, 180], 0, 180) < 150
    with pytest.raises(ValueError):
        max_observation_gap([0, 60], 0, 120)


@pytest.mark.parametrize("closures", [[], [9], [10, 10], [1, float("nan")]])
def test_insufficient_closures(closures):
    with pytest.raises(ValueError):
        measure_heavy([SlotUse(0, 0, 1)], closures)


def test_no_work_is_not_accepted_as_zero_occupancy():
    with pytest.raises(ValueError):
        measure_pool([], 0, 60, 1)
    with pytest.raises(ValueError):
        SlotUse(10, 5, 15)
