"""Detener escritores y obtener savepoints F01 antes de una copia física."""

import argparse
import fcntl
import getpass
import json
import re
import time
from contextlib import contextmanager
from pathlib import Path
from urllib.parse import quote
from uuid import uuid4

import httpx

from scripts.demo import Airflow
from scripts.evidence import ROOT
from scripts.recovery_report import check as check_flink_restore
from scripts.status import COMPOSE
from scripts.volume_backup import FLINK_STATUS, backup, command, confirmed_stops, write_json

DAG = "flink_operational_release"
STOP = "STOP_WITH_SAVEPOINT"


def database(compose, db, sql, **variables):
    args = [arg for key, value in variables.items() for arg in ("-v", f"{key}={value}")]
    return (
        command(
            *compose,
            "exec",
            "-T",
            "postgres-platform",
            "psql",
            "-XAtq",
            "-v",
            "ON_ERROR_STOP=1",
            "-U",
            "postgres",
            "-d",
            db,
            *args,
            input=sql.encode(),
        )
        .decode()
        .strip()
    )


def jobs(compose):
    return json.loads(
        database(compose, "platform_control", "SET ROLE backup_operator;\n" + FLINK_STATUS)
    )


def publication(compose):
    return database(
        compose,
        "warehouse",
        """SET ROLE semantic_publisher;
        SELECT jsonb_build_object('gold',(SELECT to_jsonb(a) FROM ops.active_release a WHERE dataset='payments'),
            'semantic',(SELECT to_jsonb(a) FROM ops.active_semantic_release a WHERE model='payments'));""",
    )


def release(api, compose, job, action, track, timeout=780):
    identity, approval = "manual__backup_" + uuid4().hex, str(uuid4())
    track(dict(run_id=identity, approval_id=approval, action=action, job_key=job["job_key"]))
    fields = {key: job[key] for key in ("job_key", "expected_generation", "model_release")}
    approved = database(
        compose,
        "platform_control",
        """SET ROLE backup_operator;
           INSERT INTO control.flink_approval(approval_id,job_key,action,expected_generation,
                model_release,approved_by,valid_until)
           SELECT :'approval',job_key,:'action',generation,model_release,current_user,
                  clock_timestamp()+interval '15 minutes'
           FROM control.flink_job
           WHERE job_key=:'job_key' AND generation=:'expected_generation'::bigint
             AND model_release=:'model_release'
           RETURNING approval_id;""",
        approval=approval,
        action=action,
        **fields,
    )
    if approved != approval:
        raise ValueError("Cambió la generación antes de autorizar la operación")
    api.run(DAG, dict(**fields, action=action, approval_id=approval), identity=identity)
    wait_operation(api, identity, timeout)
    result = next(row for row in jobs(compose) if row["job_key"] == job["job_key"])
    expected = "STOPPED" if action == STOP else "RUNNING"
    if result["state"] != expected or (action == STOP and not result["savepoint"]):
        raise ValueError("F01 no confirmó el estado " + expected)
    if result["expected_generation"] != job["expected_generation"] + int(action != STOP):
        raise ValueError("Generación F01 inesperada")
    if action == "START" and job["savepoint"]:
        return verify_restored(result, job["savepoint"], identity, approval)
    return {**result, "run_id": identity, "approval_id": approval}


def wait_operation(api, identity, timeout, *, allow_missing=False):
    path = f"/{DAG}/dagRuns/{quote(identity, safe='')}"
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            state = api.request("GET", path)["state"]
        except httpx.HTTPStatusError as exc:
            if allow_missing and exc.response.status_code == 404:
                return
            raise
        if state == "failed":
            if allow_missing:
                return
            raise RuntimeError("Falló la operación F01 " + identity)
        if state == "success":
            return
        time.sleep(3)
    raise TimeoutError("Sin estado terminal de F01 " + identity)


def verify_restored(result, path, identity, approval):
    with httpx.Client(base_url="http://127.0.0.1:8081", trust_env=False, timeout=15) as client:
        running = client.get("/jobs/overview").raise_for_status().json()["jobs"]
        status = client.get(f"/jobs/{result['job_id']}/checkpoints").raise_for_status().json()
    return check_flink_restore(
        {
            **result,
            "generation": result["expected_generation"],
            "savepoint_path": path,
            "run_id": identity,
            "approval_id": approval,
        },
        running,
        status,
    )


def connected(client, timeout=240):
    client.headers.pop("Authorization", None)
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            return Airflow(client)
        except (httpx.TransportError, httpx.HTTPStatusError) as exc:
            if isinstance(exc, httpx.HTTPStatusError) and exc.response.status_code in {401, 403}:
                raise
            time.sleep(3)
    raise TimeoutError("Airflow no se recuperó tras el respaldo")


def pages(api, route, key, params=None):
    offset = 0
    while True:
        result = api.request(
            "GET", route, params={**(params or {}), "limit": 100, "offset": offset}
        )
        rows = result[key]
        yield from rows
        offset += len(rows)
        if not rows or offset >= result["total_entries"]:
            return


def schedule(api, dag, state):
    if dag in {".", ".."} or not dag:
        raise ValueError("Identificador de DAG inválido")
    api.request("PATCH", "/" + quote(dag, safe=""), json={"scheduling_state": state})


def drain_dags(api, dags, deadline):
    for dag in dags:
        schedule(api, dag, "draining")
    pending = set(dags)
    while pending:
        current = {item["dag_id"]: item["scheduling_state"] for item in pages(api, "", "dags")}
        if missing := pending - current.keys():
            raise ValueError("DAG ausente durante el drenaje en " + ", ".join(sorted(missing)))
        pending = {dag for dag in pending if current.get(dag) != "paused"}
        if not pending:
            break
        if time.monotonic() >= deadline:
            raise TimeoutError("Drenaje pendiente en " + ", ".join(sorted(pending)))
        time.sleep(3)


def drain_airflow(api, dags, deadline):
    drain_dags(api, dags, deadline)
    while any(
        pages(
            api,
            "/~/dagRuns/~/taskInstances",
            "task_instances",
            {
                "state": ["running", "queued", "restarting"],
            },
        )
    ):
        if time.monotonic() >= deadline:
            raise TimeoutError("Hay tareas activas en Airflow tras el drenaje")
        time.sleep(3)


def validate_ports(compose):
    for service, port in (("airflow-api-server", "8080"), ("flink-jobmanager", "8081")):
        if command(*compose, "port", service, port).decode().strip() != f"127.0.0.1:{port}":
            raise ValueError("El puerto local no corresponde al proyecto para " + service)


@contextmanager
def operation(project):
    directory = ROOT / "artifacts" / "backups"
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    with (directory / f".{project}.lock").open("a") as file:
        fcntl.flock(file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield directory / f".{project}.recovery.json"


def compensate(compose, client, state, journal):
    def track(item):
        state["operations"].append(item)
        write_json(journal, state)

    if state["restart"]:
        command(
            *compose,
            "up",
            "--detach",
            "--no-deps",
            "--no-build",
            "--no-recreate",
            "--wait",
            "--wait-timeout",
            "300",
            *state["services"],
            timeout=330,
        )
    validate_ports(compose)
    api = connected(client)
    errors = []
    resumed = []
    for name, expected in state["running"].items():
        try:
            pending = [row for row in state["operations"] if row["job_key"] == name]
            if pending:
                wait_operation(api, pending[-1]["run_id"], 780, allow_missing=True)
            job = next(row for row in jobs(compose) if row["job_key"] == name)
            if job["state"] == "STOPPED" and job["expected_generation"] == expected:
                confirmed_stops([job])
                schedule(api, DAG, "active")
                resumed.append(release(api, compose, job, "START", track))
            elif job["state"] == "RUNNING" and job["expected_generation"] == expected + 1:
                if not pending or pending[-1]["action"] != "START":
                    raise ValueError("Reanudación de Flink ajena a la operación")
                resumed.append(
                    verify_restored(
                        job, job["savepoint"], pending[-1]["run_id"], pending[-1]["approval_id"]
                    )
                )
            elif (
                job["state"] != "RUNNING"
                or job["expected_generation"] != expected
                or state["restart"]
            ):
                raise ValueError("Generación o estado de Flink inesperado en " + name)
        except Exception as exc:
            errors.append(exc)
    if state["restart"]:
        try:
            if publication(compose) != state["publication"]:
                raise ValueError("Cambió la publicación Gold o semántica durante el respaldo")
        except Exception as exc:
            errors.append(exc)
    for dag in dict.fromkeys([DAG, *state["active"]]):
        try:
            schedule(api, dag, state["dags"][dag])
        except Exception as exc:
            errors.append(exc)
    if errors:
        raise ExceptionGroup(f"Recuperación pendiente. Estado guardado en {journal}", errors)
    journal.unlink()
    return resumed


def capture(project, path: Path):
    with operation(project) as journal:
        if journal.exists():
            raise ValueError(f"Hay una recuperación pendiente en {journal}")
        return capture_locked(project, path, journal)


def capture_locked(project, path, journal):
    if path.exists() or not path.parent.is_dir():
        raise ValueError("El respaldo requiere un directorio nuevo con un padre existente")
    compose = [*COMPOSE, "-p", project]
    services = command(*compose, "ps", "--status", "running", "--services").decode().splitlines()
    if not {"airflow-api-server", "airflow-worker", "flink-jobmanager"} <= set(services):
        raise ValueError("El proyecto activo requiere Airflow y Flink operativos")
    validate_ports(compose)
    if any(not re.fullmatch(r"[a-z][a-z0-9-]+", service) for service in services):
        raise ValueError("Inventario Compose inválido")
    with httpx.Client(base_url="http://127.0.0.1:8080", trust_env=False, timeout=20) as client:
        api = Airflow(client)
        inventory = {item["dag_id"]: item["scheduling_state"] for item in pages(api, "", "dags")}
        if DAG not in inventory:
            raise ValueError("F01 no está disponible")
        active = [name for name, status in inventory.items() if status == "active"]
        pending = [name for name, status in inventory.items() if status != "paused"]
        initial = jobs(compose)
        state = dict(
            operator=getpass.getuser(),
            backup_path=str(path),
            services=services,
            dags=inventory,
            active=active,
            publication=None,
            restart=False,
            operations=[],
            running={
                job["job_key"]: job["expected_generation"]
                for job in initial
                if job["state"] == "RUNNING"
            },
        )
        write_json(journal, state)

        def track(item):
            state["operations"].append(item)
            write_json(journal, state)

        try:
            drain_airflow(api, pending, time.monotonic() + 900)
            schedule(api, DAG, "active")
            for job in initial:
                if job["state"] == "RUNNING":
                    release(api, compose, job, STOP, track)
            drain_airflow(api, [DAG], time.monotonic() + 90)
            savepoints = confirmed_stops(jobs(compose))
            state["publication"] = publication(compose)
            state["restart"] = True
            write_json(journal, state)
            command(*compose, "stop", "--timeout", "35", *services, timeout=150)
            report = backup("compose", project, path, savepoints=savepoints)
        except BaseException as failure:
            try:
                compensate(compose, client, state, journal)
            except BaseException as recovery:
                raise BaseExceptionGroup(
                    f"Respaldo y recuperación pendientes. Revisar {journal}", [failure, recovery]
                ) from None
            raise
        resumed = compensate(compose, client, state, journal)
    return {
        **report,
        "operator": state["operator"],
        "resumed_jobs": resumed,
        "source_publication": json.loads(state["publication"]),
    }


def resume(project):
    with (
        operation(project) as journal,
        httpx.Client(base_url="http://127.0.0.1:8080", trust_env=False, timeout=20) as client,
    ):
        if not journal.is_file():
            raise ValueError("El proyecto carece de un respaldo pendiente de reanudación")
        state = json.loads(journal.read_text())
        resumed = compensate([*COMPOSE, "-p", project], client, state, journal)
        return {"project": project, "operator": state["operator"], "resumed_jobs": resumed}


def main():
    parser = argparse.ArgumentParser(
        description="Arrancar ambos jobs F01 en un proyecto de prueba nuevo"
    )
    parser.add_argument("--test-project", required=True)
    project = parser.parse_args().test_project
    if not re.fullmatch(r"edep-test-[a-f0-9]{16}", project):
        parser.error("Se requiere un proyecto aislado")
    compose = [*COMPOSE, "-p", project]
    validate_ports(compose)
    initial = jobs(compose)
    if len(initial) != 2 or any(
        row["state"] not in {"NEW", "RUNNING"}
        or (row["state"] == "NEW") != (row["expected_generation"] == 0)
        for row in initial
    ):
        raise ValueError("Se requieren los dos jobs en estado NEW o RUNNING")
    with httpx.Client(base_url="http://127.0.0.1:8080", trust_env=False, timeout=20) as client:
        api = connected(client)
        original = api.request("GET", "/" + DAG)["scheduling_state"]
        try:
            schedule(api, DAG, "active")
            for job in initial:
                if job["state"] == "NEW":
                    release(api, compose, job, "START", lambda _: None)
        finally:
            schedule(api, DAG, original)


if __name__ == "__main__":
    main()
