from scripts.pool_usage import summary


def test_capacity_only_counts_complete_intervals():
    start = dict(
        scheduled_when="2026-12-10T00:00:00Z",
        queued_when="2026-12-10T00:00:01Z",
        start_date="2026-12-10T00:00:02Z",
        end_date="2026-12-10T00:00:06Z",
        state="success",
        pool="light_io",
        pool_slots=1,
        try_number=1,
    )
    stats = summary(
        [
            start,
            start | {"try_number": 2},
            start | {"start_date": None},
            start | {"queued_when": "2026-12-10T00:00:05Z"},
        ],
        {"light_io": {"slots": 2}},
    )
    assert stats["pools"]["light_io"] == dict(occupancy=0.5, peak=1, p95=2, p99=2, slots=2, tasks=1)
    assert stats["seconds"] == 4
    assert sum(stats["excluded"].values()) == 3
    assert not stats["sustained_load_certified"]
