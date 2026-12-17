from urllib.parse import unquote

import httpx
from pe.axiz.pipelines.jobs.python.operations.task_observations import attach


def test_task_inventory_paginates_each_run_and_marks_incomplete_reads():
    run = "scheduled__2026-12-15T04:10:00+00:00"
    inventory = {
        dag: {"history": [{"dag_run_id": run}], "issues": []} for dag in ("first", "second")
    }

    def handler(request):
        assert request.method == "GET" and unquote(request.url.path).endswith(
            f"/{run}/taskInstances"
        )
        dag = request.url.path.split("/")[4]
        offset = int(request.url.params["offset"])
        if dag == "second" and offset >= 100:
            return httpx.Response(503)
        count = 520 if dag == "first" else 120
        return httpx.Response(
            200,
            json={
                "task_instances": [
                    dict(
                        dag_id=dag,
                        dag_run_id=run,
                        task_id="mapped",
                        map_index=index,
                        try_number=1,
                        state="running",
                        start_date=None,
                        end_date=None,
                    )
                    for index in range(offset, min(offset + 100, count))
                ],
                "total_entries": count,
            },
        )

    with httpx.Client(
        base_url="http://test.invalid", transport=httpx.MockTransport(handler)
    ) as api:
        attach(api, inventory)
    first = inventory["first"]["history"][0]
    second = inventory["second"]["history"][0]
    assert len(first["tasks"]) == 520 and first["task_observation_complete"] is True
    assert len(second["tasks"]) == 100 and second["task_observation_complete"] is False
    assert inventory["second"]["issues"] == ["TASK_HISTORY_INCOMPLETE"]
