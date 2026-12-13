"""Orden inicial idempotente por la API pública de Airflow, recuperable tras reintentos."""

import time

import requests

from infrastructure.init.runtime import pg, secret

BASE = "http://airflow-api-server:8080"
DAG = BASE + "/api/v2/dags/flink_operational_release"


def status():
    with pg("platform_control", "grafana_reader", "metrics") as db:
        return db.execute(
            "SELECT job_key,generation,state,checkpointed FROM ops_reporting.flink_runtime ORDER BY job_key"
        ).fetchall()


def start(session, key):
    identity = "manual__bootstrap_" + key + "_1"
    request = dict(action="START", job_key=key, expected_generation=0)
    response = session.post(
        DAG + "/dagRuns",
        json=dict(dag_run_id=identity, logical_date=None, conf=request),
        timeout=12,
    )
    if response.status_code != 409:
        response.raise_for_status()
    deadline = time.monotonic() + 480
    while time.monotonic() < deadline:
        response = session.get(DAG + "/dagRuns/" + identity, timeout=12)
        response.raise_for_status()
        state = response.json()["state"]
        if state == "success":
            return
        if state == "failed":
            raise RuntimeError(
                f"F01 falló para {key}. Revisar su ejecución y reanudar la misma orden"
            )
        time.sleep(4)
    raise TimeoutError("F01 pendiente para " + key)


def bootstrap():
    jobs = status()
    if len(jobs) != 2:
        raise RuntimeError("Registro Flink incompleto")
    if any(state == "NEW" for _, _, state, _ in jobs):
        with requests.Session() as session:
            session.trust_env = False
            auth = session.post(
                BASE + "/auth/token",
                json=dict(username="admin", password=secret("airflow_admin")),
                timeout=15,
            )
            auth.raise_for_status()
            session.headers["Authorization"] = "Bearer " + auth.json()["access_token"]
            deadline = time.monotonic() + 150
            while True:
                dag = session.get(DAG, timeout=10)
                if dag.status_code != 404 or time.monotonic() >= deadline:
                    dag.raise_for_status()
                    break
                time.sleep(3)
            paused = dag.json()["is_paused"]
            if paused:
                session.patch(DAG, json=dict(is_paused=False), timeout=10).raise_for_status()
            try:
                for key, _, state, _ in jobs:
                    if state == "NEW":
                        start(session, key)
            finally:
                if paused:
                    session.patch(DAG, json=dict(is_paused=True), timeout=10).raise_for_status()
    response = requests.get("http://flink-jobmanager:8081/jobs/overview", timeout=10)
    response.raise_for_status()
    live = [j["name"] for j in response.json()["jobs"] if j["state"] == "RUNNING"]
    for key, generation, state, checkpointed in status():
        if state != "RUNNING" or not checkpointed or live.count(f"{key}-g{generation}") != 1:
            raise RuntimeError("F01 requiere recuperación explícita para " + key)
    return sorted(live)
