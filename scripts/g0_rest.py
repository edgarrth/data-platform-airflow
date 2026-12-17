"""Prueba del recorrido desde la API REST a Bronze mediante Airflow P08 con servicios reales y aislados."""

import json
import os
import secrets
import subprocess
import time
from contextlib import contextmanager
from datetime import date

import httpx
from pe.axiz.pipelines.jobs.python.ingestion import bronze, customer_fx
from pe.axiz.simulators.api.secure_preview.identity import create_verifiers
from pe.axiz.simulators.generator.references import seed_file
from psycopg import sql

from infrastructure.init.crypto import provision
from infrastructure.init.migrate import migrate
from infrastructure.init.storage import empty_project, ensure_buckets
from scripts.evidence import ROOT, record
from scripts.g0_airflow import prepare
from scripts.g0_custody import laboratory
from scripts.lakehouse.catalog import storage

REST = ROOT / "tests/integration/rest"
FRAGMENTS = ROOT / "infrastructure/compose"


def save(path, text, *, shared=False):
    with os.fdopen(os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "w") as file:
        file.write(text)
    if shared:
        path.chmod(0o444)


def compose(lab, kind, *args, timeout=100, check=True):
    files = (
        [
            FRAGMENTS / "sources.yaml",
            FRAGMENTS / "storage.yaml",
            REST / "network.yaml",
            REST / "host.yaml",
        ]
        if kind == "sources"
        else [ROOT / "tests/integration/g0/compose.yaml", REST / "airflow.yaml"]
    )
    if kind == "rest" and (lab.private / "airflow/SFTP_SETTLEMENTS").is_file():
        files.append(REST / "settlements.yaml")
    if kind == "rest" and (lab.private / "airflow/PG_SOURCE").is_file():
        files.append(ROOT / "tests/integration/source/airflow.yaml")
    env = {
        **os.environ,
        "SOURCE_PRIVATE": str(lab.private),
        "SOURCE_SEED_DIR": str(lab.private / "seed"),
        "CRYPTO_HOST_ROOT": str(lab.root),
        "RUNTIME_UID": str(os.getuid()),
        "RUNTIME_GID": str(os.getgid()),
        "RUSTFS_PRIVATE": str(lab.private),
        "G0_KEYS": str(lab.private / "airflow"),
        "SOURCE_FAULTS": json.dumps({"customers": [429], "fx-rates": [500]}),
        "G0_NETWORK": f"edep-keys-{lab.project.hex}_default",
    }
    cmd = ["docker", "compose", "-p", f"edep-{kind}-{lab.project.hex}"]
    for path in files:
        cmd.extend(["-f", str(path)])
    run = subprocess.run([*cmd, *args], env=env, timeout=timeout, text=True, capture_output=True)
    if check and run.returncode:
        print(run.stderr[-1000:], flush=True)
        raise RuntimeError(f"Compose falló en {kind} {args[0]}")
    return run.stdout.strip()


def worker_access(lab, admin, control, *, masters=False):
    password = secrets.token_hex(24)
    with lab.connection("postgres", admin=True) as pg:
        verifier = pg.pgconn.encrypt_password(password.encode(), b"rest_ingest", b"scram-sha-256")
        pg.execute(
            sql.SQL("CREATE ROLE rest_ingest LOGIN PASSWORD {}").format(
                sql.Literal(verifier.decode())
            )
        )
    control.execute("GRANT CONNECT ON DATABASE platform_control TO rest_ingest")
    control.execute("GRANT USAGE ON SCHEMA control TO rest_ingest")
    control.execute("""
        GRANT SELECT,INSERT,UPDATE ON control.data_batch,control.pipeline_checkpoint TO rest_ingest;
        GRANT SELECT,INSERT ON control.data_publication,control.extraction_window TO rest_ingest;
        GRANT INSERT ON control.metadata_outbox,control.source_ingestion_observation TO rest_ingest;
    """)
    role = storage(admin, "sts").assume_role(
        RoleArn="arn:aws:iam::123456789012:role/rest_ingest",
        RoleSessionName="edep-p08",
        DurationSeconds=3600,
        Policy=json.dumps(
            {
                "Version": "2012-10-17",
                "Statement": [
                    {
                        "Effect": "Allow",
                        "Action": ["s3:GetObject", "s3:PutObject"],
                        "Resource": [
                            "arn:aws:s3:::bronze/reference/masters/*"
                            if masters
                            else "arn:aws:s3:::bronze/reference/customer_fx/*"
                        ],
                    }
                ],
            }
        ),
    )
    keys = role["Credentials"]
    folder = lab.private / "airflow"
    folder.mkdir(mode=0o700)
    prepare(folder)
    configs = {
        "PG_PLATFORM_CONTROL": dict(
            conn_type="postgres",
            host="postgres-platform",
            port=5432,
            schema="platform_control",
            login="rest_ingest",
            password=password,
        ),
        "HTTP_CUSTOMER_FX": dict(
            conn_type="http",
            host="source-api",
            port=8000,
            password=(lab.private / "source_token").read_text(),
        ),
        "OBJECT_STORAGE": dict(
            conn_type="aws",
            host="rustfs",
            port=9000,
            login=keys["AccessKeyId"],
            password=keys["SecretAccessKey"],
            extra={"session_token": keys["SessionToken"]},
        ),
    }
    for name, config in configs.items():
        save(folder / name, json.dumps(config), shared=True)


@contextmanager
def running_sources(lab, control, warehouse, *, masters=False):
    private = lab.private
    seed = private / "seed"
    seed.mkdir(mode=0o700)
    admin = {"AccessKeyId": "edep" + secrets.token_hex(8), "SecretAccessKey": secrets.token_hex(24)}
    save(private / "access", admin["AccessKeyId"], shared=True)
    save(private / "secret", admin["SecretAccessKey"], shared=True)
    bearer = secrets.token_urlsafe(36)
    save(private / "source_token", bearer)
    login = ("preview", secrets.token_hex(24))
    create_verifiers(private / "preview_accounts", {login[0]: ("preview_reveal", login[1])})
    migrate(control)
    migrate(warehouse)
    try:
        print("Preparando RustFS y registro de claves", flush=True)
        compose(lab, "sources", "up", "-d", "--wait", "rustfs")
        root = storage(admin)
        ensure_buckets(root)
        registry = provision(
            control, warehouse, lab.project, lab.root, new_storage_check=lambda: empty_project(root)
        )
        save(
            private / "field_registry",
            json.dumps(
                {
                    version: digest.hex()
                    for (alias, version), digest in registry.approved.items()
                    if alias == "settlements_field"
                }
            ),
        )
        worker_access(lab, admin, control, masters=masters)
        print("Iniciando source-api y verificando dependencia del seed", flush=True)
        compose(lab, "sources", "up", "-d", "--wait", "source-api")
        endpoint = compose(lab, "sources", "port", "source-api", "8000")
        with httpx.Client(
            base_url="http://" + endpoint,
            headers={"Host": "127.0.0.1:8000"},
            trust_env=False,
            timeout=5.0,
        ) as api:
            if api.get("/health/ready").status_code != 503:
                raise ValueError("Readiness prematura")
            seed_id = seed_file(seed / "seed.json", date(2026, 1, 1), seed=42)
            ready = api.get("/health/ready").raise_for_status().json()
            if ready["seed_id"] != seed_id or api.get("/v1/fx-rates").status_code != 401:
                raise ValueError("Identidad o protección del origen incorrecta")
            result = api.get("/lab/secure-preview/status", auth=login).raise_for_status().json()
            if result["status"] != "WAITING_RELEASE":
                raise ValueError("Se esperaba una versión certificada pendiente")
            yield root, seed_id, api, login
    finally:
        compose(lab, "sources", "down", "--volumes", "--timeout", "5")


def airflow(lab, *, scenario=None):
    def run(*args, **opts):
        return compose(lab, "rest", *args, **opts)

    def cli(*args, **opts):
        return run("exec", "-T", "airflow-scheduler", "bash", "/opt/edep/rest.sh", *args, **opts)

    try:
        print("Migrando Airflow y levantando Celery", flush=True)
        run("up", "-d", "--wait", "postgres-airflow", "redis")
        run("up", "--exit-code-from", "airflow-init", "airflow-init", timeout=150)
        run(
            "up",
            "-d",
            "airflow-api-server",
            "airflow-scheduler",
            "airflow-dag-processor",
            "airflow-triggerer",
            "airflow-worker",
        )
        if scenario is not None:
            return scenario(cli)
        deadline = time.monotonic() + 140
        while time.monotonic() < deadline:
            if bronze.PIPELINE in cli("dags", "list", "-o", "json", check=False):
                break
            time.sleep(3)
        else:
            raise TimeoutError("P08 no quedó registrado")
        cli("dags", "unpause", bronze.PIPELINE)
        print("Esperando una ejecución programada de P08", flush=True)
        deadline = time.monotonic() + 240
        while time.monotonic() < deadline:
            runs = json.loads(cli("dags", "list-runs", bronze.PIPELINE, "-o", "json"))
            if runs:
                row = runs[-1]
                print("P08", row["state"], flush=True)
                if row["state"] == "success":
                    break
                if row["state"] == "failed":
                    raise RuntimeError("Falló P08")
            time.sleep(3)
        else:
            raise TimeoutError("P08 no terminó")
        cli("dags", "pause", bronze.PIPELINE)
        run_id = row.get("run_id") or row["dag_run_id"]
        tasks = json.loads(
            cli("tasks", "states-for-dag-run", bronze.PIPELINE, run_id, "-o", "json")
        )
        expected = {
            "resolve_window",
            "extract.fetch_profiles",
            "extract.fetch_fx",
            "verify_responses",
            "preserve_raw",
            "commit_bronze",
            "emit_asset",
        }
        if {t["task_id"] for t in tasks if t["state"] == "success"} != expected:
            raise ValueError("No se completó el grafo P08")
        return run_id, tasks
    except Exception:
        errors = run(
            "exec",
            "-T",
            "airflow-worker",
            "grep",
            "-rhE",
            "Error:|Exception:|ERROR|exc_type|exc_value",
            "/opt/airflow/logs",
            check=False,
        )
        for line in errors.splitlines()[-12:]:
            if line.startswith("{"):
                try:
                    event = json.loads(line)
                except ValueError:
                    continue
                for info in event.get("exception") or []:
                    if isinstance(info, dict):
                        print("Tipo de excepción", info.get("exc_type"))
                        message = str(info.get("exc_value", ""))
                        if not any(
                            k in message.lower()
                            for k in (
                                "password",
                                "token",
                                "secret",
                                "authorization",
                                "connection=",
                                "postgresql://",
                            )
                        ):
                            print(message[:240])
                continue
            if not any(
                k in line.lower()
                for k in ("password", "token", "secret", "authorization", "connection=")
            ):
                print(line[:320])
        raise
    finally:
        run("down", "--volumes", "--timeout", "5")


def main():
    evidence = {"status": "FAIL", "scope": "scheduled_airflow_rest_bronze"}
    try:
        with (
            laboratory() as lab,
            lab.connection("platform_control") as control,
            lab.connection("warehouse") as warehouse,
            running_sources(lab, control, warehouse) as (s3, seed, api, _),
        ):
            run_id, tasks = airflow(lab)
            window = bronze.resolve(control, run_id, seed)
            if not window["committed"] or empty_project(s3):
                raise ValueError("No se encontró la publicación")
            publication = bronze.committed(control, window)
            manifest = json.loads(customer_fx.load(s3, window, publication))
            observations = manifest["observations"]
            if [o["count"] for o in observations] != [1000, 60] or not all(
                o["retries"] >= 1 for o in observations
            ):
                raise ValueError("Conteo o recuperación REST incorrectos")
            if api.get("/health/ready").status_code != 200:
                raise ValueError("La disponibilidad de la fuente cambió")
            evidence.update(
                run_id_airflow=run_id,
                tasks=tasks,
                publication=publication,
                observations=observations,
                seed_id=seed,
                preview_before_release="WAITING_RELEASE",
            )
        evidence["status"] = "PASS"
    finally:
        print("Evidencia", record("rest-bronze", evidence).relative_to(ROOT))


if __name__ == "__main__":
    main()
