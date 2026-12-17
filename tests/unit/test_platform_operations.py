import json
from contextlib import nullcontext
from datetime import UTC, datetime, timedelta
from os import utime
from types import SimpleNamespace
from uuid import uuid4

import httpx
import pytest
from pe.axiz.pipelines.demo_schedules import cron
from pe.axiz.pipelines.jobs.python.operations import historical, retention
from pe.axiz.pipelines.jobs.python.processing.plans import collect_inputs
from pe.axiz.pipelines.jobs.python.streaming import reconcile

from scripts import demo, financial_trial, mesh_demo
from scripts.evidence import ROOT
from scripts.sbom import document


@pytest.mark.parametrize("enabled,expected", [("false", "5 * * * *"), ("true", "*/2 * * * *")])
def test_demo_schedule_is_opt_in(monkeypatch, enabled, expected):
    monkeypatch.setenv("DEMO_SCHEDULES", enabled)
    assert cron("5 * * * *", "*/2 * * * *") == expected


def test_scheduled_evidence_cannot_be_replaced_by_manual_success():
    class Client:
        def runs(self, dag):
            assert dag == "master_data_ingestion"
            return [
                {
                    "state": "success",
                    "run_type": "manual",
                    "start_date": datetime.now(UTC).isoformat(),
                }
            ]

    assert mesh_demo.seek(Client(), "master_data_ingestion", datetime.now(UTC)) is None


def test_airflow_refreshes_an_expired_session_once(tmp_path, monkeypatch):
    monkeypatch.setattr(demo, "ROOT", tmp_path)
    credentials = tmp_path / ".secrets/platform/airflow/airflow_admin"
    credentials.parent.mkdir(parents=True)
    credentials.write_text("fixture")
    tokens = iter(("expired", "current"))

    def respond(request):
        if request.url.path == "/auth/token":
            assert "Authorization" not in request.headers
            return httpx.Response(200, json={"access_token": next(tokens)})
        if request.headers["Authorization"] == "Bearer expired":
            return httpx.Response(401)
        assert request.headers["Authorization"] == "Bearer current"
        return httpx.Response(200, json={"state": "success"})

    with httpx.Client(base_url="http://airflow", transport=httpx.MockTransport(respond)) as client:
        assert demo.Airflow(client).request("GET", "/trial/dagRuns/example")["state"] == "success"


@pytest.mark.parametrize("retry_event", [False, True])
def test_rest_recovery_uses_the_audited_retry_and_archived_attempt(monkeypatch, retry_event):
    failed = dict(
        try_number=1,
        state="failed",
        start_date="2026-12-17T00:00:00Z",
        end_date="2026-12-17T00:00:10Z",
    )
    success = dict(
        try_number=2,
        state="success",
        start_date="2026-12-17T00:00:40Z",
        end_date="2026-12-17T00:00:41Z",
    )
    values = {
        "verify_responses": [
            dict(route="customers", count=2, retries=1),
            dict(route="fx-rates", count=1, retries=0),
        ],
        "commit_bronze": {"sha256": "a" * 64},
        "emit_asset": {"sha256": "a" * 64},
    }
    monkeypatch.setattr(mesh_demo, "task_value", lambda _, __, task: values[task])
    monkeypatch.setattr(
        mesh_demo,
        "pages",
        lambda *_: [
            dict(
                source_dag_id=mesh_demo.REST, source_run_id="run", source_task_id="emit_asset", id=3
            )
        ],
    )

    def response(request):
        assert request.url.params["event"] == "up_for_retry"
        entries = [{"try_number": 1, "event_log_id": 8}] if retry_event else []
        return httpx.Response(200, json={"event_logs": entries})

    with httpx.Client(base_url="http://airflow", transport=httpx.MockTransport(response)) as client:
        api = SimpleNamespace(
            client=client, request=lambda *_: {"task_instances": [failed, success]}
        )
        if retry_event:
            assert mesh_demo.rest_recovery(api, "run")["retry_event"] == 8
        else:
            with pytest.raises(ValueError, match="P08 no recuperó"):
                mesh_demo.rest_recovery(api, "run")


def test_native_financial_trial_reads_evidence_from_its_workspace(tmp_path, monkeypatch):
    work = tmp_path / "project"
    proof = work / "artifacts/evidence/G0/test/mesh-demo.json"
    proof.parent.mkdir(parents=True)
    project = "edep-test-0123456789abcdef"
    proof.write_text(json.dumps(dict(project=project, status="PASS")))
    evidence = tmp_path / "receipts"
    evidence.mkdir()

    def invoke(command, timeout):
        if "scripts.mesh_demo" in command:
            return str(proof.relative_to(work)) + "\n"
        assert "scripts.financial_trial" in command
        return json.dumps({"gold": "release"})

    monkeypatch.setattr(financial_trial, "audit", lambda *args: None)
    financial_trial.run(
        "compose", project, "python", invoke, evidence, [], workspace=work, native=True
    )
    result = json.loads((evidence / "financial.json").read_text())
    assert result["status"] == "PASS"
    assert (evidence / "mesh-demo.json").is_file()


@pytest.mark.parametrize(
    "comparison, snapshot_records, quarantined, historical_cut, allowed",
    [
        ("MATCH", 10, None, False, True),
        ("PENDING_CUT", 5, None, False, False),
        ("PENDING_CUT", 0, None, False, True),
        ("PENDING_CUT", None, None, False, False),
        ("PENDING_CUT", 0, None, True, False),
        ("MATCH", 10, True, False, False),
        ("MATCH", 10, None, True, False),
    ],
)
def test_silver_checks_cdc_validation_independently_of_delivery_ack(
    comparison, snapshot_records, quarantined, historical_cut, allowed
):
    def execute(statement, parameters):
        if "control.data_publication" in statement:
            return SimpleNamespace(
                fetchall=lambda: [(uuid4(), "s3://bronze/manifest", b"manifest")]
            )
        assert parameters[0].startswith("cdc.pg.source.payments.")
        return SimpleNamespace(
            fetchall=lambda: [
                (
                    uuid4(),
                    uuid4(),
                    datetime.now(UTC),
                    None,
                    quarantined,
                    comparison,
                    None,
                    snapshot_records,
                )
            ]
        )

    inputs = collect_inputs(
        SimpleNamespace(execute=execute), "references", require_confirmed=historical_cut
    )
    assert (inputs is not None) is allowed


def test_cdc_reemits_a_previous_change_window_without_claiming_snapshot_match(monkeypatch):
    topic = "cdc.pg.source.payments.merchants"
    item = dict(window_id=str(uuid4()), generation=str(uuid4()), dataset=topic)
    statements = []

    def execute(statement, args):
        statements.append((statement, args))
        return SimpleNamespace(fetchone=lambda: ("PENDING_CUT", datetime.now(UTC), None))

    monkeypatch.setattr(reconcile, "records", lambda *_: [{"partition": 0, "offset": 5}])
    monkeypatch.setattr(reconcile, "envelope", lambda _: ("u", b"change", b"merchant", ("m1", 2)))
    db = SimpleNamespace(execute=execute, transaction=nullcontext)
    result = reconcile.reconcile(db, object(), item, "trial")
    assert result["existing"] is False
    assert (result["comparison"], result["snapshot_records"]) == ("PENDING_CUT", 0)
    assert "emitted_at=NULL" in statements[-1][0]
    assert statements[-1][1] == ("PENDING_CUT", 0, item["window_id"])


def test_log_inventory_rejects_links_and_replacements(tmp_path):
    cutoff = datetime.now(UTC) - timedelta(days=90)
    ref = "dag_id=mesh_operations_control/run_id=scheduled__fixture/task_id=probe/attempt=1.log"
    path = tmp_path / ref
    path.parent.mkdir(parents=True)
    path.write_text("primera ejecución")
    old = (cutoff - timedelta(seconds=10)).timestamp()
    utime(path, (old, old))
    approved = retention.file_fingerprint(tmp_path, ref, cutoff)
    assert approved == retention.file_fingerprint(tmp_path, ref, cutoff)
    path.write_text("otro contenido")
    utime(path, (old, old))
    assert approved != retention.file_fingerprint(tmp_path, ref, cutoff)
    path.unlink()
    path.symlink_to(tmp_path / "external")
    with pytest.raises(ValueError, match="enlace"):
        retention.file_fingerprint(tmp_path, ref, cutoff)


def test_reprocess_cannot_adopt_current_silver_from_a_different_request(monkeypatch):
    key = str(uuid4())
    snapshot = {"merchant_history": 34}

    class Cursor:
        def fetchone(self):
            return (str(uuid4()), snapshot)

    class DB:
        def execute(self, statement, parameters):
            assert parameters == ("references",)
            return Cursor()

    monkeypatch.setattr(
        historical,
        "approval",
        lambda conn, value: (
            "merchants",
            None,
            None,
            None,
            historical.digest({}),
            None,
            "manual__historical",
        ),
    )
    monkeypatch.setattr(historical, "frozen_inputs", lambda conn, request: {})
    with pytest.raises(ValueError, match="corte histórico"):
        historical.bind(DB(), "authorizations", key, {"snapshots": snapshot})


def test_certified_merchant_history_requires_matching_approval(monkeypatch):
    effective = datetime(2026, 1, 2, tzinfo=UTC)
    gold = str(uuid4())
    prior_window, revised_window = str(uuid4()), str(uuid4())
    row = dict(
        merchant_id="MER-00001",
        source_version=2,
        effective_at=effective.isoformat(),
        _window=revised_window,
    )

    def query_target(statement, parameters=()):
        if "ops.active_release" in statement:
            return SimpleNamespace(fetchone=lambda: (gold,))
        assert parameters == (gold, [row["merchant_id"]])
        return SimpleNamespace(
            fetchall=lambda: [(row["merchant_id"], effective + timedelta(days=1))]
        )

    warehouse = SimpleNamespace(execute=query_target)
    control = SimpleNamespace(
        execute=lambda statement, key: SimpleNamespace(
            fetchone=lambda: ([{"window_id": prior_window}],)
        )
    )
    with pytest.raises(ValueError, match="HISTORICAL_MERCHANT_APPROVAL_REQUIRED"):
        historical.protect_merchant_history(control, warehouse, {}, [row])

    def approved(window):
        monkeypatch.setattr(
            historical,
            "approval",
            lambda db, key: (
                "merchants",
                effective,
                effective + timedelta(days=1),
                gold,
                b"cut",
                window,
                "manual__p18",
            ),
        )

    inputs = {"historical_request": str(uuid4())}
    approved(prior_window)
    with pytest.raises(ValueError, match="HISTORICAL_MERCHANT_APPROVAL_REQUIRED"):
        historical.protect_merchant_history(control, warehouse, inputs, [row])
    approved(revised_window)
    historical.protect_merchant_history(control, warehouse, inputs, [row])


def test_sbom_represents_locked_components_and_candidate():
    candidate = "a" * 64
    result = document(ROOT, candidate)
    assert result == document(ROOT, candidate)
    assert result["bomFormat"] == "CycloneDX"
    components = {item["bom-ref"]: item for item in result["components"]}
    assert len(components) == len(result["components"])
    assert any(key.startswith("pkg:pypi/apache-airflow@") for key in components)
    assert all(item["hashes"] for key, item in components.items() if key.startswith("pkg:pypi/"))
    assert any(key.startswith("pkg:maven/org.apache.iceberg/") for key in components)
    assert any(key.startswith("oci:postgres:") for key in components)
    assert {"name": "axiz:candidate-sha256", "value": candidate} in result["metadata"]["properties"]
