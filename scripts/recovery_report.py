"""Compara los datos de F01 con los savepoints y checkpoints del JobManager local."""

import json
import subprocess
import time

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
    if not restored.get("is_savepoint") or (restored.get("external_path") or "").rstrip("/") != row[
        "savepoint_path"
    ].rstrip("/"):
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
                SQL,
            ],
            timeout=20,
        )
    )
    if (
        not rows
        or len(rows) != 2
        or {r["job_key"] for r in rows} != {"payment_correlation_live", "fraud_risk_live"}
    ):
        raise ValueError("Sin dos secuencias de parada y recuperación autorizadas")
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
    print(record("flink-restore", dict(status="PASS", jobs=results)).relative_to(ROOT))
    for item in results:
        print(item["job_key"], item["generation"], item["checkpoint"].split("/")[-1])


if __name__ == "__main__":
    main()
