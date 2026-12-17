from uuid import uuid4

import httpx
import pytest
from pe.axiz.pipelines.jobs.python.operations.recovery import DAG, recover_run


def test_lost_ack_uses_same_deterministic_run():
    cut = {name: str(uuid4()) for name in ("payments", "settlements")}
    requests = []
    existing = {}

    def respond(request):
        import json

        if request.url.path.endswith("/" + DAG):
            return httpx.Response(200, json={"is_paused": False})
        requests.append(request.method)
        if request.method == "GET":
            assert request.url.path.endswith("/" + existing["dag_run_id"])
            return httpx.Response(200, json=existing)
        body = json.loads(request.content)
        assert body["conf"] == {"recovery_cut": cut}
        assert body["logical_date"] is None
        if existing:
            assert existing["dag_run_id"] == body["dag_run_id"]
            return httpx.Response(409)
        existing.update(
            dag_id=DAG, dag_run_id=body["dag_run_id"], state="queued", conf=body["conf"]
        )
        return httpx.Response(200, json=existing)

    with httpx.Client(transport=httpx.MockTransport(respond), base_url="http://test") as api:
        first = recover_run(api, cut)
        second = recover_run(api, dict(reversed(list(cut.items()))))
    assert first == second and first["cut"] == cut
    assert requests == ["POST", "POST", "GET"]


def test_conflicting_identity_does_not_acknowledge_another_cut():
    cut = {name: str(uuid4()) for name in ("payments", "settlements")}

    def respond(request):
        if request.url.path.endswith("/" + DAG):
            return httpx.Response(200, json={"is_paused": False})
        if request.method == "POST":
            return httpx.Response(409)
        return httpx.Response(
            200,
            json=dict(dag_id=DAG, dag_run_id=request.url.path.rsplit("/", 1)[-1], conf={}),
        )

    with (
        httpx.Client(transport=httpx.MockTransport(respond), base_url="http://test") as api,
        pytest.raises(ValueError, match="no corresponde al corte"),
    ):
        recover_run(api, cut)


def test_paused_dag_never_queues_recovery():
    cut = {name: str(uuid4()) for name in ("payments", "settlements")}

    def respond(request):
        assert request.method == "GET" and request.url.path == f"/api/v2/dags/{DAG}"
        return httpx.Response(200, json={"is_paused": True})

    with httpx.Client(transport=httpx.MockTransport(respond), base_url="http://test") as api:
        assert recover_run(api, cut) == dict(dag_id=DAG, dag_run_id=None, state="paused", cut=cut)


def test_failed_recovery_is_visible_to_operations():
    import json

    cut = {name: str(uuid4()) for name in ("payments", "settlements")}

    def respond(request):
        if request.method == "GET":
            return httpx.Response(200, json={"is_paused": False})
        body = json.loads(request.content)
        return httpx.Response(
            200,
            json=dict(dag_id=DAG, dag_run_id=body["dag_run_id"], conf=body["conf"], state="failed"),
        )

    with (
        httpx.Client(transport=httpx.MockTransport(respond), base_url="http://test") as api,
        pytest.raises(RuntimeError, match="requiere reintento autorizado"),
    ):
        recover_run(api, cut)
