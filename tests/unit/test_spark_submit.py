"""Contrato del proceso externo que ejecuta el worker de Airflow."""

import json
from unittest.mock import MagicMock

import pytest
from pe.axiz.data_engineering.airflow import spark_submit


@pytest.fixture
def process(monkeypatch):
    monkeypatch.setenv("JAVA_HOME", "/opt/java/openjdk")
    monkeypatch.setenv("SPARK_HOME", "/opt/spark")
    monkeypatch.setenv("AIRFLOW__CELERY__BROKER_URL", "sensitive")
    popen = MagicMock()
    child = popen.return_value.__enter__.return_value
    child.poll.return_value = 0
    child.returncode = 0
    child.communicate.return_value = (json.dumps({"application_id": "app-1"}), None)
    monkeypatch.setattr(spark_submit.subprocess, "Popen", popen)
    return popen, child


def test_spark_uses_client_mode_and_sanitized_environment(process):
    popen, _ = process
    assert spark_submit.probe_standalone()["application_id"] == "app-1"
    args = popen.call_args.args[0]
    assert args[args.index("--deploy-mode") + 1] == "client"
    assert args[args.index("--master") + 1] == "spark://spark-master:7077"
    assert "spark.driver.host=airflow-worker" in args
    assert "spark.cores.max=2" in args
    assert "AIRFLOW__CELERY__BROKER_URL" not in popen.call_args.kwargs["env"]
    assert "sensitive" not in " ".join(args)


def test_nonzero_exit_is_not_success(process):
    _, child = process
    child.returncode = 1
    with pytest.raises(RuntimeError, match="código 1"):
        spark_submit.probe_standalone()


def test_missing_application_id(process):
    _, child = process
    child.communicate.return_value = ("{}", None)
    with pytest.raises(ValueError, match="identificador"):
        spark_submit.probe_standalone()
