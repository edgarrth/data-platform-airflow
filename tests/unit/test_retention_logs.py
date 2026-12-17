from datetime import UTC, datetime

import httpx
from pe.axiz.pipelines.jobs.python.operations.retention import terminal


def test_retention_requires_a_newer_terminal_run_even_when_another_run_is_active():
    cutoff = datetime(2026, 6, 1, tzinfo=UTC)
    latest = {"state": "success", "end_date": "2026-02-01T00:00:00Z"}
    original = {"state": "success", "end_date": "2026-02-01T00:00:00Z"}

    def response(request):
        if request.url.path.endswith("/scheduled__old"):
            return httpx.Response(200, json=original)
        assert request.url.params.get_list("state") == ["success", "failed"]
        assert request.url.params["order_by"] == "-end_date"
        return httpx.Response(200, json={"dag_runs": [latest]})

    with httpx.Client(
        base_url="http://airflow",
        transport=httpx.MockTransport(response),
    ) as api:
        assert not terminal(api, "dag", "scheduled__old", cutoff, preserve_latest=True)
        latest["end_date"] = "2026-03-01T00:00:00Z"
        assert terminal(api, "dag", "scheduled__old", cutoff, preserve_latest=True)
        original["state"] = "running"
        assert not terminal(api, "dag", "scheduled__old", cutoff, preserve_latest=True)
