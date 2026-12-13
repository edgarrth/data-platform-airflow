"""Prueba aislada de Airflow con Celery, PostgreSQL, Redis, OpenSSH y Spark."""

import base64
import hashlib
import json
import os
import re
import secrets
import subprocess
import tempfile
import time
from pathlib import Path

from scripts.evidence import ROOT, record

DAG = "g0_sftp_overlap"
SPARK_DAG = "g0_spark_standalone"
PROCESSING = ROOT / "infrastructure/compose/processing.yaml"
COMPOSE = ROOT / "tests/integration/g0/compose.yaml"


def prepare(folder: Path) -> None:
    """El directorio privado se destruye al terminar el proyecto de prueba."""
    for name in ("admin", "application", "broker", "jwt", "api"):
        (folder / name).write_text(secrets.token_hex(32))
    (folder / "fernet").write_text(base64.urlsafe_b64encode(secrets.token_bytes(32)).decode())
    (folder / "cache").write_text("requirepass " + (folder / "broker").read_text() + "\n")
    subprocess.run(
        [
            "ssh-keygen",
            "-q",
            "-t",
            "ed25519",
            "-N",
            "",
            "-C",
            "edep-g0",
            "-f",
            str(folder / "reader"),
        ],
        check=True,
        timeout=15,
    )
    public = folder / "reader.pub"
    public.write_text('restrict,command="internal-sftp -R" ' + public.read_text())
    # Compose monta cada archivo por separado para usuarios distintos. El directorio
    # padre permanece 0700 en el host durante todo el ciclo de vida.
    for file in folder.iterdir():
        file.chmod(0o444)


def run(folder: Path, project: str) -> dict[str, object]:
    """Arranca un proyecto único y limpia exclusivamente los recursos de ese ensayo."""
    env = {**os.environ, "G0_KEYS": str(folder)}

    def compose(*args: str, timeout: int = 60, check: bool = True) -> str:
        result = subprocess.run(
            ["docker", "compose", "-p", project, "-f", str(COMPOSE), "-f", str(PROCESSING), *args],
            capture_output=True,
            text=True,
            env=env,
            timeout=timeout,
        )
        if check and result.returncode:
            # No incluir las variables de conexión ni el contenido de los secretos.
            print(f"Compose terminó con código {result.returncode}")
            raise RuntimeError(f"Error de Compose en {args[0]}")
        return result.stdout

    def cli(*args: str, check: bool = True) -> str:
        return compose(
            "exec", "-T", "airflow-scheduler", "bash", "/opt/edep/runtime.sh", *args, check=check
        )

    try:
        print(f"Preparando {project}", flush=True)
        compose(
            "up",
            "-d",
            "--wait",
            "--wait-timeout",
            "80",
            "postgres-airflow",
            "redis",
            "sftp",
            "spark-master",
            "spark-worker-1",
            "spark-worker-2",
            timeout=120,
        )
        key = compose("exec", "-T", "sftp", "cat", "/config/ssh_host_keys/ssh_host_ed25519_key.pub")
        if not key.startswith("ssh-ed25519 "):
            raise ValueError("Clave de servidor inesperada")
        connection = {
            "conn_type": "sftp",
            "host": "sftp",
            "port": 2222,
            "login": "reader",
            "extra": {
                "no_host_key_check": False,
                "allow_host_key_change": False,
                "host_key": " ".join(key.split()[:2]),
                "look_for_keys": False,
                "key_file": "/run/secrets/reader_key",
            },
        }
        path = folder / "sftp_connection"
        path.write_text(json.dumps(connection))
        path.chmod(0o444)
        print("Migrando PostgreSQL y verificando pools", flush=True)
        compose("up", "--exit-code-from", "airflow-init", "airflow-init", timeout=150)
        print("Iniciando Airflow con CeleryExecutor", flush=True)
        compose(
            "up",
            "-d",
            "airflow-api-server",
            "airflow-dag-processor",
            "airflow-scheduler",
            "airflow-triggerer",
            "airflow-worker",
        )
        run_id = f"manual__{project}"
        deadline = time.monotonic() + 110
        while time.monotonic() < deadline:
            deployed = cli("dags", "list", "--output", "json", check=False)
            if all(name in deployed for name in (DAG, SPARK_DAG)):
                break
            time.sleep(3)
        else:
            raise TimeoutError("Airflow no registró ambos DAGs")

        def run_dag(name, expected_tasks):
            cli("dags", "unpause", name)
            cli("dags", "trigger", name, "--run-id", run_id)
            print(f"DAG disparado {name}", flush=True)
            deadline = time.monotonic() + 240
            while time.monotonic() < deadline:
                state = cli("dags", "state", name, run_id).strip().splitlines()[-1]
                print("Estado", state, flush=True)
                if state == "success":
                    break
                if state == "failed":
                    raise RuntimeError(f"Falló el DAG {name}")
                time.sleep(4)
            else:
                raise TimeoutError(f"El DAG {name} no finalizó dentro del plazo")
            tasks = json.loads(cli("tasks", "states-for-dag-run", name, run_id, "-o", "json"))
            if {row["task_id"] for row in tasks} != expected_tasks or any(
                row["state"] != "success" or not row["start_date"] or not row["end_date"]
                for row in tasks
            ):
                raise ValueError("Falta evidencia de finalización de tareas")
            return tasks

        tasks = run_dag(DAG, {"read_first", "read_second", "verify"})
        output = compose(
            "exec",
            "-T",
            "airflow-worker",
            "grep",
            "-rhoE",
            "g0_overlap_ns=[0-9]+",
            "/opt/airflow/logs",
        )
        match = re.search(r"g0_overlap_ns=(\d+)", output)
        if not match or int(match[1]) <= 0:
            raise ValueError("Falta la medida de solapamiento")
        spark_tasks = run_dag(SPARK_DAG, {"submit"})
        digest = hashlib.sha256(run_id.encode()).hexdigest()
        report = json.loads(
            compose(
                "exec", "-T", "airflow-worker", "cat", f"/opt/airflow/logs/g0-reports/{digest}.json"
            )
        )
        if report["run_id"] != run_id:
            raise ValueError("Informe de Spark de otra ejecución")
        spark = report["result"]
        if {r["host"] for r in spark["executors"]} != {"spark-worker-1", "spark-worker-2"}:
            raise ValueError("Evidencia incompleta de ejecutores")
        images = sorted(set(compose("config", "--images").splitlines()))
        worker_image = compose("images", "-q", "airflow-worker").strip()
        return {
            "tasks": tasks,
            "spark_tasks": spark_tasks,
            "spark_standalone": spark,
            "processing_sha256": hashlib.sha256(PROCESSING.read_bytes()).hexdigest(),
            "images": images,
            "worker_image_id": worker_image,
            "compose_sha256": hashlib.sha256(COMPOSE.read_bytes()).hexdigest(),
            "sdk_sha256": hashlib.sha256(
                (
                    ROOT / "artifacts/wheels/axiz_data_engineering-0.1.0-py3-none-any.whl"
                ).read_bytes()
            ).hexdigest(),
            "bytes_per_read": (ROOT / "artifacts/fixtures/g0/parallel.bin").stat().st_size,
            "dag_id": DAG,
            "dag_run_id": run_id,
            "overlap_ns": int(match[1]),
            "airflow_version": cli("version").strip().splitlines()[-1],
        }
    except (RuntimeError, ValueError, TimeoutError, subprocess.SubprocessError):
        logs = compose("logs", "--no-color", "--tail", "35", check=False)
        task_errors = compose(
            "exec",
            "-T",
            "airflow-worker",
            "grep",
            "-rhE",
            "ERROR|Exception|Error:",
            "/opt/airflow/logs",
            check=False,
        )
        for line in (logs + "\n" + task_errors).splitlines():
            if re.search(
                r"error|failed|fatal|invalid|unhealthy|exception|denied|not found", line, re.I
            ) and not re.search(r"password|token|secret|private|://|connection=|key=", line, re.I):
                print(line[:250])
        raise
    finally:
        compose("down", "--volumes", "--timeout", "5", timeout=90)


def main() -> None:
    project = "edep-g0-" + secrets.token_hex(5)
    evidence = {"scope": "airflow_sftp_spark_integration", "project": project, "status": "FAIL"}
    try:
        with tempfile.TemporaryDirectory(dir=ROOT / "artifacts") as tmp:
            folder = Path(tmp)
            prepare(folder)
            result = run(folder, project)
        evidence.update(result, status="PASS")
        print("Solapamiento (ns)", result["overlap_ns"])
    finally:
        print("Evidencia", record("airflow-sftp", evidence).relative_to(ROOT))


if __name__ == "__main__":
    main()
