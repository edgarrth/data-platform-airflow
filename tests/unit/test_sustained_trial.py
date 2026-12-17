from datetime import UTC, datetime

import pytest

from scripts.pool_usage import ROUTES
from scripts.sustained_trial import REFERENCE, measure


def iso(value):
    return datetime.fromtimestamp(value, UTC).isoformat()


def execution(dag, name, pool, due, duration=1):
    return dict(
        dag_id=dag,
        dag_run_id=f"scheduled__{due}",
        task_id=name,
        pool=pool,
        pool_slots=1,
        run_type="scheduled",
        run_after=iso(due),
        scheduled_when=iso(due),
        queued_when=iso(due),
        start_date=iso(due + 0.25),
        end_date=iso(due + duration),
        state="success",
        try_number=1,
    )


@pytest.mark.parametrize("gap", (False, True))
def test_capacity_requires_every_route_to_pass_the_gap_budget(gap):
    begin = 7200
    tasks = [
        execution(dag, "cron_task", "outside", begin + index * (3600 // frequency))
        for dag, frequency in REFERENCE.items()
        for index in range(frequency)
    ]
    tasks.extend(
        [
            execution("example", "control", "control_plane", begin + 2),
            execution(
                "settlements_ingestion", "receive.transfer_and_encrypt", "light_io", begin + 2
            ),
            execution("sftp_arrival_discovery", "rehash_committed_files", "light_io", begin + 2),
            execution(
                "financial_gold_build", "build_dimensions_facts_marts", "heavy_compute", begin + 6
            ),
            execution(
                "ml_feature_build", "freeze_point_in_time_features", "heavy_compute", begin + 9
            ),
        ]
    )
    observations = [
        dict(route=route, observed=iso(at), due=iso(at))
        for route in ROUTES
        for at in range(begin, begin + 3601, 60)
        if not (gap and route == "settlements" and begin < at < begin + 180)
    ]
    definitions = {
        name: dict(slots=slots)
        for name, slots in (("control_plane", 1), ("light_io", 2), ("heavy_compute", 1))
    }
    result = measure(tasks, observations, definitions, begin)
    assert result["status"] == ("FAILED" if gap else "PASS")
    assert result["pools"]["light_io"]["peak"] == 2
    assert result["pools"]["control_plane"]["start_p99_seconds"] == 0.25
