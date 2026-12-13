import json
from unittest.mock import Mock

import pytest

from scripts.provisioning import SOURCES, inspect
from scripts.qualification import verify
from scripts.release import qualified
from scripts.validate_all import close_controller, missing_evidence_test, receipt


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
