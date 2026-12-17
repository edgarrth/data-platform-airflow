import json
from unittest.mock import Mock
from zipfile import ZipFile

import pytest

from scripts import candidate, validate_all
from scripts.provisioning import SOURCES, inspect
from scripts.qualification import verify
from scripts.release import include_receipt, qualified
from scripts.validate_all import close_controller, missing_evidence_test, receipt


def test_candidate_archive_uses_public_sources(tmp_path, monkeypatch):
    for name in (*candidate.FILES, "pipelines/config/acceptance_matrix.yaml"):
        path = tmp_path / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(name)
    for name in (
        ".validation/definitions/diseno-tecnicov2.13.md",
        ".validation/implementacion-v2.13/estado.md",
    ):
        path = tmp_path / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("Documento de trabajo local")
    monkeypatch.setattr(candidate, "ROOT", tmp_path)
    matrix = tmp_path / "pipelines/config/acceptance_matrix.yaml"
    monkeypatch.setattr(candidate, "MATRIX", matrix)
    archive_path = tmp_path / "candidate.zip"
    candidate.build(archive_path)
    with ZipFile(archive_path) as archive:
        assert "README.md" in archive.namelist()
        assert not any(name.startswith(".validation/") for name in archive.namelist())
        manifest = json.loads(archive.read("MANIFEST.json"))
        assert manifest["acceptance_matrix_sha256"] == candidate.sha(matrix.read_bytes())


def test_incomplete_controller_does_not_certify(tmp_path):
    for mode in ("compose", "host"):
        folder = tmp_path / mode
        folder.mkdir()
        proof = folder / "build.json"
        proof.write_text("{}")
        receipt(tmp_path, mode, "AT-54", "sample", [proof])
    close_controller(tmp_path, "sample")
    assert verify(tmp_path, "AT-63", "host", "sample")[0] == "FAILED"
    assert verify(tmp_path, "AT-01", "compose", "sample")[0] == "NOT_RUN"


@pytest.mark.parametrize("secondary", [False, True])
def test_controller_requires_both_scales(tmp_path, monkeypatch, secondary):
    monkeypatch.setattr(validate_all, "load_matrix", lambda: [{"id": "AT-54"}])
    for mode in ("compose", "host"):
        proof = tmp_path / mode / "runtime/startup.json"
        proof.parent.mkdir(parents=True)
        proof.write_text("{}")
        receipt(tmp_path, mode, "AT-54", "sample", [proof])
        receipt(tmp_path, mode, "workload-tiny", "sample", [proof])
        if secondary:
            receipt(tmp_path, mode, "workload-small", "sample", [proof])
    close_controller(tmp_path, "sample")
    assert verify(tmp_path, "AT-63", "host", "sample")[0] == ("PASS" if secondary else "FAILED")


@pytest.mark.parametrize(
    "capacity,equal,expected",
    [(False, True, "BLOCKED"), (True, False, "FAILED"), (True, True, "PASS")],
)
def test_cross_mode_gate_compares_results_and_requires_capacity(
    tmp_path, capacity, equal, expected
):
    for mode in ("compose", "host"):
        proof = tmp_path / mode / "runtime/financial.json"
        proof.parent.mkdir(parents=True)
        observed = "10.25"
        if mode == "host":
            observed = "10.250" if equal else "10.26"
        row = dict(
            start="2026-01-01", end="2026-01-02", metric="amount", observed={"PEN": observed}
        )
        proof.write_text(
            json.dumps(dict(mode=mode, status="PASS", checks=dict(queries=dict(positive=[row]))))
        )
        for number in range(66, 80):
            receipt(tmp_path, mode, f"AT-{number}", "sample", [proof])
        if capacity:
            receipt(tmp_path, mode, "AT-28", "sample", [proof])
            receipt(tmp_path, mode, "sustained-load", "sample", [proof])
    validate_all.cross_mode_receipts(tmp_path, "sample")
    assert verify(tmp_path, "AT-80", "host", "sample")[0] == expected


def test_packaged_receipt_has_its_original_proof(tmp_path):
    proof = tmp_path / "host/runtime/proof.json"
    proof.parent.mkdir(parents=True)
    proof.write_text("{}")
    receipt(tmp_path, "host", "AT-54", "sample", [proof])
    contents = {}
    include_receipt(contents, tmp_path, "host", "AT-54", "sample")
    archive = tmp_path / "extracted"
    for name, body in contents.items():
        path = archive / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(body)
    assert verify(archive / "evidence", "AT-54", "host", "sample")[0] == "PASS"
    proof.write_text('{"status":"changed"}')
    with pytest.raises(ValueError, match="Falta evidencia válida"):
        include_receipt(contents, tmp_path, "host", "AT-54", "sample")


def test_evidence_removal_only_mutates_copy(tmp_path):
    mode = "compose"
    actual = tmp_path / mode
    actual.mkdir()
    first = actual / "proof.txt"
    first.write_text("verified")
    assert missing_evidence_test(tmp_path, mode, "candidate")["status"] == "BLOCKED"
    receipt(tmp_path, mode, "AT-54", "candidate", [first])
    outcome = missing_evidence_test(tmp_path, mode, "candidate")
    assert outcome["status"] == "PASS" and outcome["removed"] == first.name
    assert first.read_text() == "verified"
    assert verify(tmp_path, "AT-54", mode, "candidate")[0] == "PASS"


def test_missing_cases_prevent_release(tmp_path):
    reports = tmp_path / "results"
    reports.mkdir()
    (reports / "acceptance.json").write_text(json.dumps(dict(counts=dict(PASS=562), results=[])))
    with pytest.raises(ValueError, match="incompleta"):
        qualified(tmp_path, "sample")


@pytest.mark.parametrize("fault", ["database", "time", "dashboard", "source", "health", None])
def test_provisioning_uses_live_grafana_contract(fault):
    dashboards = [f"dashboard-{count}" for count in range(9)]
    sources = [
        dict(uid=k, url=v, user="grafana_reader", jsonData={"database": "platform_control"})
        for k, v in SOURCES.items()
    ]
    if fault == "database":
        next(s for s in sources if s["uid"] == "edep-postgres-ops")["jsonData"]["database"] = (
            "airflow"
        )
    if fault == "source":
        sources.append(dict(uid="unexpected", url="postgres-airflow:5432"))

    def get(path, **opts):
        if path == "datasources":
            data = sources
        elif path.endswith("/health"):
            data = dict(status="ERROR" if fault == "health" else "OK")
        elif path == "search":
            data = [dict(uid=u) for u in dashboards]
            if fault == "dashboard":
                data.pop()
        else:
            data = dict(
                dashboard=dict(
                    uid=path.split("/")[-1],
                    time={"from": "now-1h" if fault == "time" else "now-24h", "to": "now"},
                )
            )
        response = Mock()
        response.raise_for_status.return_value.json.return_value = data
        return response

    api = Mock(get=get)
    if fault:
        with pytest.raises((ValueError, RuntimeError)):
            inspect(api, dashboards)
    else:
        assert len(inspect(api, dashboards)["dashboards"]) == 9


def test_interruption_preserves_case_states_without_certification(tmp_path, monkeypatch):
    import json

    from scripts import qualification

    monkeypatch.setattr(qualification, "ROOT", tmp_path)
    rows = [
        dict(id=f"AT-{number}", mode=mode, status="PASS")
        for mode in qualification.MODES
        for number in range(281)
    ]
    folder = tmp_path / "results"
    assert qualification.report(folder, rows, interrupted=True) is False
    assert json.loads((folder / "acceptance.json").read_text())["status"] == "INTERRUPTED"
    assert not list(tmp_path.glob(".acceptance-*"))
