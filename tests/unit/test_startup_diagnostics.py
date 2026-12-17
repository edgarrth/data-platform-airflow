import json

from scripts.startup_diagnostics import inspect


def test_startup_trace_records_failure_without_log_values(tmp_path):
    host = tmp_path / "artifacts/host"
    host.mkdir(parents=True)
    (tmp_path / "supervisor.log").write_text("source-api iniciado\nseed arrancando\n")
    (host / "seed.log").write_text(
        '\n  File "/tmp/lab/private-directory/infrastructure/init/seed.py", line 257, in main\n'
        "psycopg.errors.UniqueViolation: elemento interno de prueba\n"
        "RuntimeError: valor sensible de prueba\n"
        "eysynthetic.eyexample.ZfragmentoDeAutenticacion\n"
    )
    (tmp_path / "runtime.log").write_text(
        "seed-1              | Traceback (most recent call last):\n"
        'seed-1              |   File "/opt/app/model.py", line 24, in prepare\n'
        "seed-1              | ValueError: dato del simulador\n"
    )
    result = inspect(tmp_path)
    assert result["supervisor.log"][-1] == {"process": "seed", "status": "arrancando"}
    assert result["seed.log"] == [
        {"file": "seed.py", "line": 257, "function": "main"},
        {"exception": "UniqueViolation"},
        {"exception": "RuntimeError"},
    ]
    assert result["runtime.log"][-1] == {"exception": "ValueError"}
    text = json.dumps(result)
    for value in (
        "private-directory",
        "elemento interno",
        "valor sensible",
        "dato del simulador",
        "ZfragmentoDeAutenticacion",
    ):
        assert value not in text


def test_startup_trace_records_spark_phase_and_exit_code(tmp_path):
    host = tmp_path / "artifacts/host"
    host.mkdir(parents=True)
    (tmp_path / "supervisor.log").write_text("spark-streaming terminado -9\n")
    (host / "spark-streaming.log").write_text(
        "spark-streaming entrada-kafka lista\n"
        "26/12/14 22:52:10 ERROR MicroBatchExecution: detalles de la fuente privada\n"
        'Exception in thread "main" java.lang.UnsupportedOperationException: detalle interno\n'
    )
    assert inspect(tmp_path) == {
        "supervisor.log": [{"process": "spark-streaming", "status": "terminado", "exit_code": -9}],
        "spark-streaming.log": [
            {"spark_phase": "entrada-kafka"},
            {"spark_logger": "MicroBatchExecution"},
            {"exception": "UnsupportedOperationException"},
        ],
    }


def test_startup_trace_records_known_prometheus_targets_only(tmp_path):
    host = tmp_path / "artifacts/host"
    host.mkdir(parents=True)
    (host / "ready.log").write_text(
        "prometheus-target source-api:8000 TIMEOUT\n"
        "prometheus-target secret-internal-name:1234 NO_SAMPLE\n"
    )
    assert inspect(tmp_path) == {
        "ready.log": [{"prometheus_target": "source-api:8000", "condition": "TIMEOUT"}],
    }
