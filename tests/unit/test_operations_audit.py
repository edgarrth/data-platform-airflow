import json

import httpx
from pe.axiz.pipelines.jobs.python.operations.audit import attach


def run(run_id, state):
    return dict(dag_run_id=run_id, state=state, end_date="2026-12-15T03:28:52Z")


def entry(run_id, state, audit_id, when):
    return dict(
        dag_id="historical_reprocessing",
        run_id=run_id,
        event="patch_dag_run",
        extra=json.dumps(dict(state=state)),
        event_log_id=audit_id,
        when=when,
    )


def test_audit_is_bound_to_the_terminal_run_and_state():
    changed, native, recovered = (
        run("changed", "failed"),
        run("native", "failed"),
        run("recovered", "success"),
    )
    inventory = {"historical_reprocessing": {"history": [changed, native, recovered], "issues": []}}

    def handler(req):
        assert req.url.path == "/api/v2/eventLogs" and req.url.params["event"] == "patch_dag_run"
        log = [
            entry("changed", "failed", 12, "2026-12-15T03:28:54Z"),
            entry("native", "failed", 13, "2026-12-15T03:27:55Z"),
            entry("recovered", "failed", 14, "2026-12-15T03:28:53Z"),
        ]
        return httpx.Response(200, json=dict(event_logs=log, total_entries=3))

    with httpx.Client(
        base_url="http://airflow.test", transport=httpx.MockTransport(handler)
    ) as api:
        attach(api, inventory)
    assert changed["airflow_audit"]["event_log_id"] == 12
    assert "airflow_audit" not in native and "airflow_audit" not in recovered


def test_unavailable_audit_degrades_state_observation():
    inventory = {"historical_reprocessing": dict(history=[run("case", "success")], issues=[])}
    transport = httpx.MockTransport(lambda _: httpx.Response(403))
    with httpx.Client(base_url="http://airflow.test", transport=transport) as api:
        attach(api, inventory)
    assert inventory["historical_reprocessing"]["issues"] == ["STATE_AUDIT_INCOMPLETE"]
