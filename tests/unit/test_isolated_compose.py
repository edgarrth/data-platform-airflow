from pathlib import Path

import pytest

from scripts.isolated_compose import risk_delivered, validate_project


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
