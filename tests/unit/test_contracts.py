"""Comprueba los contratos de configuración antes de tocar servicios."""

import configparser
import json

import pytest
import yaml
from dotenv import dotenv_values
from jsonschema import Draft202012Validator
from pe.axiz.data_engineering.ingestion.sftp import Policy

from scripts.acceptance import MATRIX, load_matrix
from scripts.evidence import ROOT
from scripts.preflight import inspect


def test_processing_registry():
    folder = ROOT / "pipelines/config"
    schema = json.loads((folder / "processing_registry.schema.json").read_text())
    registry = yaml.safe_load((folder / "processing_registry.yaml").read_text())
    Draft202012Validator.check_schema(schema)
    Draft202012Validator(schema).validate(registry)
    rows = registry["dags"]
    assert len({row["id"] for row in rows}) == len({row["dag_id"] for row in rows}) == 50
    assert len({mesh for row in rows for mesh in row["mesh"]}) == 9
    assert registry["transport_window"] == {"max_seconds": 1800, "max_records": 50000}


def test_airflow_runtime_budget():
    root = ROOT / "infrastructure/config/airflow"
    cfg = configparser.ConfigParser()
    cfg.read(root / "airflow.cfg")
    pools = json.loads((root / "pools.json").read_text())
    assert {k: v["slots"] for k, v in pools.items()} == {
        "control_plane": 1,
        "light_io": 2,
        "heavy_compute": 1,
    }
    assert (
        sum(v["slots"] for v in pools.values())
        == cfg.getint("celery", "worker_concurrency")
        == cfg.getint("core", "parallelism")
    )
    assert cfg.getboolean("core", "dags_are_paused_at_creation")
    assert cfg["core"]["executor"] == "CeleryExecutor"


def test_settings():
    settings = dotenv_values(ROOT / ".env.example")
    assert Policy.from_settings(settings) == Policy(60, 3, 120, 150)
    for key, value in (("SFTP_DISCOVERY_SECONDS", "45"), ("SFTP_MAX_OBSERVATION_GAP_SECONDS", "1")):
        with pytest.raises(ValueError):
            Policy.from_settings({**settings, key: value})


@pytest.mark.parametrize("fault", ["duplicate", "missing", "future", "result"])
def test_matrix_rejects_corruption(tmp_path, fault):
    data = yaml.safe_load(MATRIX.read_text())
    criteria = data["criteria"]
    if fault == "duplicate":
        criteria.append(criteria[0])
    elif fault == "missing":
        criteria.pop()
    elif fault == "future":
        criteria[0]["prerequisites"] = ["G7"]
    else:
        criteria[0]["status"] = "PASS"
    target = tmp_path / "invalid.yaml"
    target.write_text(yaml.safe_dump(data))
    with pytest.raises(ValueError):
        load_matrix(target)


def test_preflight_without_engine(monkeypatch):
    monkeypatch.setattr("scripts.preflight.query", lambda *args: None)
    report = inspect("host")
    assert report["status"] == "BLOCKED"
    assert any("Docker Engine" in s for s in report["blockers"])
