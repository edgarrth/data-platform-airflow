"""Compara los datos de F01 con los savepoints y checkpoints del JobManager local."""

import argparse
import json
import re
import subprocess
import time
from urllib.parse import quote

from scripts.evidence import ROOT, record
from scripts.status import COMPOSE

SQL = """SELECT json_agg(row_to_json(t)) FROM (
  SELECT j.job_key,j.job_id,j.generation,j.savepoint_path,
         prior.run_id AS stop_run, resumed.run_id AS start_run,prior.generation AS previous_generation
  FROM control.flink_job j
  JOIN control.flink_operation prior ON prior.job_key=j.job_key AND prior.action='STOP_WITH_SAVEPOINT'
    AND prior.generation=j.generation-1 AND prior.savepoint_path=j.savepoint_path
    AND prior.finished_at IS NOT NULL AND prior.approval_id IS NOT NULL
  JOIN control.flink_operation resumed ON resumed.job_key=j.job_key AND resumed.job_id=j.job_id
    AND resumed.generation=j.generation AND resumed.action='START'
    AND resumed.finished_at>prior.finished_at AND resumed.approval_id IS NOT NULL
  WHERE j.state='RUNNING' ORDER BY j.job_key
) t"""


CHECKPOINT_SQL = """SELECT json_agg(row_to_json(t)) FROM (
  SELECT j.job_key,j.job_id,j.generation,j.model_release,
         prior.job_id AS previous_id,prior.generation AS previous_generation,
         resumed.run_id AS start_run,a.approval_id
  FROM control.flink_job j
  JOIN control.flink_operation resumed ON resumed.job_key=j.job_key
    AND resumed.generation=j.generation AND resumed.job_id=j.job_id
    AND resumed.action='START' AND resumed.finished_at IS NOT NULL
    AND resumed.evidence->>'state'='RUNNING'
  JOIN control.flink_approval a ON a.approval_id=resumed.approval_id
    AND a.job_key=j.job_key AND a.action=resumed.action
    AND a.expected_generation=j.generation-1 AND a.model_release=j.model_release
    AND a.valid_until>resumed.created_at
  JOIN control.flink_operation prior ON prior.job_key=j.job_key
    AND prior.generation=a.expected_generation AND prior.finished_at<resumed.created_at
    AND prior.job_id IS NOT NULL AND prior.job_id<>j.job_id
    AND prior.evidence->>'state'='RUNNING'
  WHERE j.state='RUNNING' AND j.owner IS NULL AND NOT EXISTS (
    SELECT FROM control.flink_operation stop WHERE stop.job_key=j.job_key
      AND stop.generation=prior.generation AND stop.action='STOP_WITH_SAVEPOINT'
  ) ORDER BY j.job_key
) t"""


def checkpoint_origin(row, order):
    """Vincula la ruta adquirida por F01 con la orden autorizada y el JobID previo."""
    expected = {
        "job_key": row["job_key"],
        "generation": row["generation"],
        "expected_generation": row["previous_generation"],
        "previous_id": row["previous_id"],
        "approval_id": row["approval_id"],
        "run": row["start_run"],
        "model_release": row["model_release"],
        "action": "START",
        "state": "RUNNING",
    }
    path = order.get("checkpoint") or ""
    prefix = (
        f"s3://artifacts/checkpoints/flink/{row['job_key']}/"
        f"{row['previous_generation']}/{row['previous_id']}/chk-"
    )
    if (
        any(order.get(k) != v for k, v in expected.items())
        or not row["approval_id"]
        or row["previous_generation"] + 1 != row["generation"]
        or not re.fullmatch(re.escape(prefix) + "[1-9][0-9]*", path)
    ):
        raise ValueError("Orden F01 o checkpoint de origen incompatible")
    return path


def origins(rows):
    import httpx

    with httpx.Client(base_url="http://127.0.0.1:8080", trust_env=False, timeout=20) as api:
        password = (ROOT / ".secrets/platform/airflow/airflow_observer").read_text().strip()
        token = api.post(
            "/auth/token", json={"username": "observer", "password": password}
        ).raise_for_status()
        api.headers["Authorization"] = "Bearer " + token.json()["access_token"]
        for row in rows:
            run = quote(row["start_run"], safe="")
            path = "/api/v2/dags/flink_operational_release/dagRuns/" + run
            if api.get(path).raise_for_status().json()["state"] != "success":
                raise ValueError("F01 sin confirmar")
            task = path + "/taskInstances/preflight.acquire_job_lease/xcomEntries/return_value"
            order = api.get(task).raise_for_status().json()["value"]
            row["checkpoint_origin"] = checkpoint_origin(row, order)


def check(row, jobs, status):
    key = row["job_key"]
    generation = row["generation"]
    live = [
        j
        for j in jobs
        if j["name"].startswith(key + "-g") and j["state"] not in ("CANCELED", "FAILED", "FINISHED")
    ]
    if (
        len(live) != 1
        or live[0]["state"] != "RUNNING"
        or live[0]["jid"] != row["job_id"]
        or live[0]["name"] != f"{key}-g{generation}"
    ):
        raise ValueError("Escritor inesperado en " + key)
    latest = status["latest"]
    restored = latest.get("restored") or {}
    current = latest.get("completed") or {}
    path = (restored.get("external_path") or "").rstrip("/")
    if "checkpoint_origin" in row:
        # La CLI de Flink también etiqueta como savepoint un checkpoint cargado con -s.
        number = int(row["checkpoint_origin"].rsplit("chk-", 1)[1])
        if (
            path != row["checkpoint_origin"]
            or restored.get("id") != number
            or type(current.get("id")) is not int
            or current["id"] <= number
            or not restored.get("restore_timestamp")
            or current.get("trigger_timestamp", 0) <= restored["restore_timestamp"]
        ):
            raise ValueError("No se confirmó recuperación y avance desde el checkpoint en " + key)
    elif not restored.get("is_savepoint") or path != row["savepoint_path"].rstrip("/"):
        raise ValueError("No se confirmó restauración desde el savepoint autorizado en " + key)
    expected = f"s3://artifacts/checkpoints/flink/{key}/{generation}/{row['job_id']}/chk-{current.get('id')}"
    if (
        current.get("external_path") != expected
        or not -5 <= time.time() - current["trigger_timestamp"] / 1000 <= 180
    ):
        raise ValueError("Checkpoint posterior ausente o vencido en " + key)
    return {**row, "restored": restored["external_path"], "checkpoint": expected}


def main():
    import httpx

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--checkpoint", action="store_true", help="Verificar START tras perder el JobManager"
    )
    args = parser.parse_args()
    rows = json.loads(
        subprocess.check_output(
            [
                *COMPOSE,
                "exec",
                "-T",
                "postgres-platform",
                "psql",
                "-U",
                "ingest",
                "-d",
                "platform_control",
                "-XAt",
                "-v",
                "ON_ERROR_STOP=1",
                "-c",
                CHECKPOINT_SQL if args.checkpoint else SQL,
            ],
            timeout=20,
        )
    )
    if (
        not rows
        or len(rows) != 2
        or {r["job_key"] for r in rows} != {"payment_correlation_live", "fraud_risk_live"}
    ):
        raise ValueError("Sin dos secuencias de recuperación autorizadas")
    if args.checkpoint:
        origins(rows)
    with httpx.Client(base_url="http://127.0.0.1:8081", trust_env=False, timeout=15) as client:
        jobs = client.get("/jobs/overview").raise_for_status().json()["jobs"]
        results = [
            check(
                row,
                jobs,
                client.get("/jobs/" + row["job_id"] + "/checkpoints").raise_for_status().json(),
            )
            for row in rows
        ]
    mode = "checkpoint" if args.checkpoint else "savepoint"
    print(record("flink-restore", dict(status="PASS", origin=mode, jobs=results)).relative_to(ROOT))
    for item in results:
        print(item["job_key"], item["generation"], item["checkpoint"].split("/")[-1])


if __name__ == "__main__":
    main()
