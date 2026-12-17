"""Comprueba el fan-out de maestros y el mapping SFTP con ejecuciones nativas."""

import json
import os
import re
import time
from datetime import UTC, datetime

import httpx

from scripts.coordinated_backup import drain_dags
from scripts.demo import Airflow
from scripts.evidence import ROOT, record
from scripts.master_checks import DAG, find_execution, publication
from scripts.mesh_demo import run_path
from scripts.native_backfill import sql
from scripts.pool_usage import pages

SETTLEMENTS = "settlements_ingestion"


def settlements(api, project):
    (path,) = (ROOT / "artifacts/evidence/G0").glob("*/mesh-demo.json")
    proof = json.loads(path.read_text())
    native = proof["dags"][SETTLEMENTS]
    if proof["project"] != project or native["run_type"] != "asset_triggered":
        raise ValueError("La descarga mapeada pertenece a otro recorrido")
    run = native["dag_run_id"]
    route = "/api/v2/dags" + run_path(SETTLEMENTS, run) + "/taskInstances"
    rows = list(pages(api.client, route, "task_instances"))
    mapped = [
        row
        for row in rows
        if row["task_id"] == "receive.transfer_and_encrypt"
        and row["map_index"] >= 0
        and row["state"] == "success"
    ]
    merged = next(row for row in rows if row["task_id"] == "validate.collect_manifests")
    if (
        len({row["map_index"] for row in mapped}) < 2
        or merged["state"] != "success"
        or max(datetime.fromisoformat(row["end_date"]) for row in mapped)
        > datetime.fromisoformat(merged["start_date"])
    ):
        raise ValueError("P01 no completó la descarga mapeada y su fan-in")
    return {
        "run": run,
        "maps": [row["map_index"] for row in mapped],
        "fan_in": merged["start_date"],
    }


def observe(api, project):
    sftp = settlements(api, project)
    previous = api.request("GET", "/" + DAG)["is_paused"]
    since = datetime.now(UTC)
    changes = sql(
        project,
        """
        BEGIN;
        UPDATE payments.customers SET segment=CASE WHEN segment='retail' THEN 'business' ELSE 'retail' END
        WHERE customer_id=(SELECT min(customer_id) FROM payments.customers)
        RETURNING json_build_object('dataset','customers','version',source_version,'at',updated_at);
        UPDATE payments.merchants SET name_synthetic=name_synthetic || ' verificación de malla'
        WHERE merchant_id=(SELECT min(merchant_id) FROM payments.merchants)
        RETURNING json_build_object('dataset','merchants','version',source_version,'at',updated_at);
        COMMIT;
        """,
        database="source",
    )
    if {row["dataset"] for row in changes if row["version"] > 1} != {"customers", "merchants"}:
        raise ValueError("Faltan los dos estímulos de maestros")
    try:
        api.pause(DAG, False)
        deadline = time.monotonic() + 480
        while time.monotonic() < deadline:
            try:
                masters = find_execution(api.client, scheduled_after=since)
            except LookupError:
                time.sleep(5)
                continue
            commit = publication(masters["batch_id"])
            rows = sql(
                project,
                """
                SELECT json_build_object('dataset',route,'rows',record_count,'pages',page_count)
                FROM control.source_ingestion_observation WHERE batch_id=:'batch';
                """,
                batch=masters["batch_id"],
            )
            if (
                commit["rows"] != masters["rows"]
                or sum(row["rows"] for row in rows) != commit["rows"]
                or not {"customers", "merchants"}
                <= {row["dataset"] for row in rows if row["rows"] and row["pages"]}
            ):
                raise ValueError("P06 no confirmó el lote de los estímulos")
            return dict(
                status="PASS",
                project=project,
                changes=changes,
                masters=masters,
                sftp=sftp,
                routes=rows,
            )
        raise TimeoutError("P06 no registró el solapamiento de las extracciones")
    finally:
        if previous:
            drain_dags(api, [DAG], time.monotonic() + 150)


def main():
    project = os.getenv("COMPOSE_PROJECT_NAME", "")
    if not re.fullmatch(r"edep-test-[a-f0-9]{16}", project):
        raise ValueError("El ensayo de paralelo requiere un proyecto aislado")
    with httpx.Client(base_url="http://127.0.0.1:8080", trust_env=False, timeout=20) as client:
        result = observe(Airflow(client), project)
    print(record("parallel-trial", result).relative_to(ROOT))


if __name__ == "__main__":
    main()
