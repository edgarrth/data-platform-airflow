import json
import signal
import time
from pathlib import Path
from unittest.mock import Mock

import pytest

from scripts import coordinated_backup
from scripts.isolated_compose import risk_delivered, validate_project, verify_seed


@pytest.fixture
def project(tmp_path):
    return {
        "name": "edep-test-abc",
        "services": {str(n): {} for n in range(36)},
        "volumes": {"objects": {"name": "edep-test-abc_objects"}},
        "networks": {"data": {"name": "edep-test-abc_data"}},
        "secrets": {"role": {"file": str(tmp_path / "role")}},
    }


def test_isolated_project(project, tmp_path):
    validate_project(project, "edep-test-abc", tmp_path)


def test_verify_seed_checks_the_counts_of_the_selected_scale(tmp_path):
    ready = tmp_path / "ready.json"
    ready.write_text(json.dumps({"seed": {"payments": 10000, "events": 42}}))
    run = Mock(return_value=json.dumps({"payments": 10000}))
    verify_seed(ready, "python", "tiny", run)
    assert run.call_args.args[0][-1] == "tiny"
    run.return_value = json.dumps({"payments": 100000})
    with pytest.raises(ValueError, match="escala solicitada"):
        verify_seed(ready, "python", "tiny", run)


def test_backup_resume_recovers_other_jobs_and_dag_flags_after_partial_failure(
    monkeypatch, tmp_path
):
    journal = tmp_path / "recovery.json"
    jobs = [
        dict(
            job_key=name,
            state="STOPPED",
            expected_generation=3,
            savepoint="s3://fixture",
            run_id="stop-" + name,
            approval_id="permit-" + name,
        )
        for name in ("fraud_risk_live", "payment_correlation_live")
    ]
    dag = coordinated_backup.DAG
    state = dict(
        restart=True,
        services=["airflow-api-server"],
        publication="{}",
        running={job["job_key"]: 3 for job in jobs},
        operations=[],
        dags={dag: "paused", "source": "active"},
        active=["source"],
    )
    api = Mock()
    launch = Mock(side_effect=[TimeoutError("Falló fraude"), {"generation": 4}])
    monkeypatch.setattr(coordinated_backup, "command", Mock())
    monkeypatch.setattr(coordinated_backup, "validate_ports", Mock())
    monkeypatch.setattr(coordinated_backup, "connected", lambda _: api)
    monkeypatch.setattr(coordinated_backup, "publication", lambda _: "{}")
    monkeypatch.setattr(coordinated_backup, "jobs", lambda _: jobs)
    monkeypatch.setattr(coordinated_backup, "release", launch)
    coordinated_backup.write_json(journal, state)
    with pytest.raises(ExceptionGroup, match="Recuperación pendiente") as problem:
        coordinated_backup.compensate([], None, state, journal)
    assert len(problem.value.exceptions) == 1
    assert [call.args[2]["job_key"] for call in launch.call_args_list] == [
        job["job_key"] for job in jobs
    ]
    assert [call.kwargs["json"] for call in api.request.call_args_list][-2:] == [
        {"scheduling_state": "paused"},
        {"scheduling_state": "active"},
    ]
    assert json.loads(journal.read_text())["running"] == state["running"]


def test_backup_uses_native_airflow_drain_before_waiting_for_tasks(monkeypatch):
    api = Mock()
    scans = iter(
        [
            [{"dag_id": "source", "scheduling_state": "draining"}],
            [{"dag_id": "source", "scheduling_state": "paused"}],
            [{"state": "running"}],
            [],
        ]
    )
    observe = Mock(side_effect=lambda *args: iter(next(scans)))
    monkeypatch.setattr(coordinated_backup, "pages", observe)
    monkeypatch.setattr(coordinated_backup.time, "sleep", Mock())
    coordinated_backup.drain_airflow(api, ["source"], time.monotonic() + 30)
    api.request.assert_called_once_with("PATCH", "/source", json={"scheduling_state": "draining"})
    assert [call.args[1] for call in observe.call_args_list] == [
        "",
        "",
        "/~/dagRuns/~/taskInstances",
        "/~/dagRuns/~/taskInstances",
    ]


def test_ready_requires_new_risk_deliveries():
    streams = {
        "risk.velocity.v1": {"current": 10000},
        "risk.predictions.v1": {"current": 10000},
        "risk.correlations.v1": {"current": 1},
        "risk.kpis.provisional.v1": {"current": 1},
    }
    assert risk_delivered(streams, 10000)
    for topic in streams:
        assert not risk_delivered({**streams, topic: {"legacy": 10000}}, 10000)
    streams["risk.velocity.v1"] = {"current": 9999}
    assert not risk_delivered(streams, 10000)


@pytest.mark.parametrize("resource", ["volumes", "networks", "secrets", "bind", "project"])
def test_reject_shared_state(project, tmp_path, resource):
    if resource == "bind":
        project["services"]["0"]["volumes"] = [dict(type="bind", source=str(Path.cwd()))]
    elif resource == "secrets":
        project["secrets"]["role"]["file"] = str(tmp_path.parent / "role")
    elif resource == "project":
        project["name"] = "edep"
    else:
        next(iter(project[resource].values()))["external"] = True
    with pytest.raises(ValueError):
        validate_project(project, "edep-test-abc", tmp_path)


def test_only_record_diagnostic_types(tmp_path):
    from scripts.task_diagnostics import failures

    logs = tmp_path / "dag_id=master_data_ingestion/run_id=private/task_id=extract_full_consistent"
    logs.mkdir(parents=True)
    (logs / "attempt=1.log").write_text('{"level":"error","exception":"TypeError: private"}')
    (logs / "attempt=2.log").write_text(
        '{"level":"info","event":"AirflowFailException deprecated"}'
    )
    (logs / "attempt=3.log").symlink_to(logs / "attempt=1.log")
    assert failures(tmp_path) == [
        dict(
            dag="master_data_ingestion",
            task="extract_full_consistent",
            attempt="1",
            exceptions=["TypeError"],
        )
    ]


def test_interrupted_trial_preserves_build_identity_and_status(tmp_path, monkeypatch):
    from scripts import isolated_compose

    def stop(*args, **kwargs):
        raise isolated_compose.TrialInterrupted(143)

    monkeypatch.setattr(isolated_compose, "ROOT", tmp_path)
    monkeypatch.setattr(isolated_compose, "unpack", lambda *_: "a" * 64)
    monkeypatch.setattr(isolated_compose, "run", stop)
    with pytest.raises(isolated_compose.TrialInterrupted) as exc:
        isolated_compose.trial("host")
    assert exc.value.code == 143
    (proof,) = (tmp_path / "artifacts/evidence/G6").glob("*/startup.json")
    result = json.loads(proof.read_text())
    assert result["status"] == "INTERRUPTED" and result["candidate"] == "a" * 64


def test_nested_trial_shields_interrupted_cleanup():
    from scripts.isolated_compose import TrialInterrupted, trial_signals

    previous = signal.getsignal(signal.SIGTERM)
    with trial_signals():
        with pytest.raises(TrialInterrupted), trial_signals():
            signal.raise_signal(signal.SIGTERM)
        assert signal.getsignal(signal.SIGTERM) == signal.SIG_IGN
        signal.raise_signal(signal.SIGTERM)
    assert signal.getsignal(signal.SIGTERM) == previous
