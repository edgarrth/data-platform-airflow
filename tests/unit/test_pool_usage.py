from datetime import UTC, datetime

from scripts.pool_usage import (
    concurrency,
    observation_interval,
    queue_series,
    route_summary,
    summary,
)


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


def utc(seconds):
    return datetime.fromtimestamp(seconds, UTC).isoformat()


def test_route_gap_requires_observations_on_both_sides():
    observations = [
        dict(route="fees", observed=utc(instant), due=utc(instant - 2))
        for instant in (30, 60, 160, 220)
    ]
    observations += [dict(route="settlements", observed=utc(90), due=None)]
    report = route_summary(observations, 45, 205)
    assert report["fees"]["maximum_gap_seconds"] == 100
    assert report["fees"]["p99_delay_seconds"] == 2
    assert report["settlements"]["maximum_gap_seconds"] is None
    assert report["adjustments"]["count"] == 0


def test_queue_keeps_oldest_task_pending_across_intervals():
    tasks = [
        dict(
            pool="light_io",
            try_number=1,
            state="success",
            scheduled_when=utc(10),
            start_date=utc(75),
            end_date=utc(84),
        ),
        dict(
            pool="light_io",
            try_number=1,
            state="queued",
            scheduled_when=utc(16),
            start_date=None,
            end_date=None,
        ),
    ]
    early, later = queue_series(tasks, ["light_io"], 0, 120)
    assert (early["arrivals"], early["depth"], early["oldest_pending_seconds"]) == (2, 2, 50)
    assert (later["completions"], later["depth"], later["oldest_pending_seconds"]) == (1, 1, 104)


def test_observation_interval_requires_scheduled_coverage_on_every_route():
    polls = [
        dict(route=route, observed=utc(when + delay), due=utc(when))
        for route, delay in (("settlements", 2), ("fees", 5), ("adjustments", 9))
        for when in (0, 60, 120)
    ]
    polls.append(dict(route="adjustments", observed=utc(188), due=None))
    interval = observation_interval(polls)
    assert interval["begin"] == utc(9) and interval["end"] == utc(122)
    assert interval["seconds"] == 113
    assert all(route["maximum_gap_seconds"] == 60 for route in interval["routes"].values())
    assert (
        observation_interval(
            [poll for poll in polls if poll["route"] != "adjustments" or not poll["due"]]
        )
        is None
    )


def test_spark_contention_requires_real_wait_and_light_overlap():
    spark = dict(dag_id="lab", state="success", pool="heavy_compute", pool_slots=1, try_number=1)
    rows = [
        spark | dict(task_id="iceberg", scheduled_when=utc(1), start_date=utc(2), end_date=utc(10)),
        spark | dict(task_id="delta", scheduled_when=utc(3), start_date=utc(11), end_date=utc(20)),
    ]
    rows.extend(
        spark
        | dict(
            pool="light_io",
            task_id=f"light_{start}",
            scheduled_when=utc(1),
            start_date=utc(start),
            end_date=utc(end),
        )
        for start, end in ((4, 7), (5, 6))
    )
    definition = dict(queue="spark", pool="heavy_compute")
    graph = {"dags": {"P24": dict(dag="lab", tasks={"iceberg": definition, "delta": definition})}}
    proof = dict(
        instances=rows,
        pools={"heavy_compute": dict(slots=1, peak=1), "light_io": dict(slots=2, peak=2)},
    )
    assert concurrency(proof, graph)
    rows[1]["scheduled_when"] = utc(11)
    assert not concurrency(proof, graph)
    rows[1]["scheduled_when"] = utc(3)
    rows[2].update(start_date=utc(14), end_date=utc(17))
    rows[3].update(start_date=utc(15), end_date=utc(16))
    assert not concurrency(proof, graph)
    proof["pools"]["light_io"]["peak"] = 1
    assert not concurrency(proof, graph)
