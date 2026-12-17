"""Entrega una liquidación tardía después de observar el sensor diferido."""

import argparse
import time
from uuid import uuid4

import httpx

from scripts.demo import Airflow
from scripts.evidence import ROOT, record
from scripts.mesh_demo import run_path, tasks
from scripts.native_backfill import sql
from scripts.quality_trial import Trial

DAG = "settlements_ingestion"
SENSOR = "receive.wait_for_expected_file"
STABILITY = "receive.wait_expected_stability"


def wait_state(api, run, task, states, timeout):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        observed = tasks(api, DAG, run).get(task)
        if observed in states:
            return observed
        if api.request("GET", run_path(DAG, run))["state"] == "failed":
            raise ValueError("La entrega tardía falló antes de alcanzar " + task)
        time.sleep(2)
    raise TimeoutError("No se observó el estado esperado en " + task)


def observe(trial):
    api = trial.api
    project = trial.project
    identities = {
        dag: api.request("GET", "/" + dag)["is_paused"]
        for dag in (DAG, "sftp_arrival_discovery", "settlements_silver")
    }
    try:
        api.pause("settlements_silver", True)
        api.pause("sftp_arrival_discovery", False)
        api.pause(DAG, False)
        token = uuid4().hex[:16]
        plan = trial.source("late_plan", token)
        name = plan["file"]
        run = api.run(DAG, {"expected_file": name})
        wait_state(api, run, SENSOR, {"deferred"}, 180)
        trial.source("late_begin", token)
        wait_state(api, run, SENSOR, {"success"}, 65)
        wait_state(api, run, STABILITY, {"up_for_reschedule"}, 90)
        deadline = time.monotonic() + 150
        while time.monotonic() < deadline:
            partial = sql(
                project,
                """
                SELECT to_json(status) FROM control.sftp_observation
                WHERE source_id='sftp_settlements' AND remote_path=:'file' AND current_generation;
                """,
                file="/inbound/" + name,
            )
            if partial:
                break
            time.sleep(3)
        if partial not in (["OBSERVED"], ["WRITING"]):
            raise ValueError("P30 no registró el fragmento antes de autorizar su descarga")
        if sql(
            project,
            """
            SELECT to_json(count(*)) FROM control.file_registry
            WHERE source_id='sftp_settlements' AND remote_path=:'file';
            """,
            file="/inbound/" + name,
        ) != [0]:
            raise ValueError("La captura se confirmó durante la carga parcial")
        source = trial.source("late_finish", token)
        wait_state(api, run, "publish.emit_asset", {"success"}, 550)
        if source != plan:
            raise ValueError("El estímulo no coincide con los bytes depositados")
        batch = trial.capture(source)
        registered = sql(
            project,
            """
            SELECT json_build_object('generations',count(DISTINCT observation_generation),
                                     'committed',count(*) FILTER (WHERE status='RAW_COMMITTED'))
            FROM control.sftp_observation WHERE remote_path=:'file';
            """,
            file="/inbound/" + name,
        )
        if (
            len(registered) != 1
            or registered[0]["committed"] != 1
            or registered[0]["generations"] < 2
        ):
            raise ValueError("P30 no registró el cambio de generación y una sola captura")
        return dict(
            status="PASS",
            project=project,
            run=run,
            batch=batch,
            sha256=source["sha256"],
            deferred=True,
            stability_rescheduled=True,
            partial_commits=0,
            **registered[0],
        )
    finally:
        for dag, state in identities.items():
            api.pause(dag, state)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=("compose", "host"), required=True)
    args = parser.parse_args()
    with httpx.Client(base_url="http://127.0.0.1:8080", trust_env=False, timeout=20) as client:
        result = observe(Trial(args.mode, Airflow(client), 1200))
    print(record("sftp-late-trial", result).relative_to(ROOT))


if __name__ == "__main__":
    main()
