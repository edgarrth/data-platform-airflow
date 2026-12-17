"""Ejecuta dos intervalos históricos de P05 y una variante sin manifest aprobado."""

import json
import os
import re
import subprocess
import time
from datetime import datetime
from uuid import uuid4

import httpx

from scripts.coordinated_backup import drain_dags
from scripts.demo import Airflow
from scripts.evidence import ROOT, record
from scripts.master_checks import task_value
from scripts.mesh_demo import run_path, tasks
from scripts.status import COMPOSE

DAG = "authorizations_incremental_load"
MANIFESTS = """
SELECT json_build_object('run',w.run_id,'start',h.interval_start,'end',h.interval_end,
 'batch',b.batch_id,'key',p.target_ref,'sha256',encode(p.manifest_sha256,'hex'),
 'contract',b.contract_version)
FROM control.poll_history h JOIN control.data_batch b USING(batch_id)
JOIN control.data_publication p USING(batch_id) JOIN control.extraction_window w USING(batch_id)
WHERE w.pipeline_id='authorizations_incremental_load' AND h.mode='incremental'
 AND h.interval_start IS NOT NULL AND b.state='COMMITTED'
 AND p.dataset='authorizations' AND p.status='COMMITTED' AND p.target_type='BRONZE'
 AND p.target_ref=b.manifest_uri
ORDER BY h.interval_end DESC LIMIT 10;
"""


def sql(project, query, *, database="platform_control", **variables):
    service = {
        "platform_control": "postgres-platform",
        "warehouse": "postgres-platform",
        "source": "postgres-source",
    }[database]
    args = [
        *COMPOSE,
        "-p",
        project,
        "exec",
        "-T",
        service,
        "psql",
        "-XAtq",
        "-U",
        "postgres",
        "-d",
        database,
        "-v",
        "ON_ERROR_STOP=1",
    ]
    for name, value in variables.items():
        args.extend(("-v", f"{name}={value}"))
    output = subprocess.check_output(args, text=True, input=query, cwd=ROOT, timeout=20)
    return [json.loads(line) for line in output.splitlines()]


def authorize(project, request, rows):
    sql(
        project,
        """
    SET SESSION AUTHORIZATION operations_approver;
    INSERT INTO control.replay_input(request_id,interval_start,interval_end,batch_id,
        manifest_sha256,contract_version)
    SELECT :'request'::uuid,r.start,r."end",r.batch,decode(r.sha256,'hex'),r.contract
    FROM jsonb_to_recordset(:'inputs'::jsonb)
         AS r(start timestamptz,"end" timestamptz,batch uuid,sha256 text,contract text);
    """,
        request=request,
        inputs=json.dumps(rows),
    )


def status(project, request):
    return sql(
        project,
        """
    SELECT json_build_object('cursor',to_jsonb(c),'publications',(
      SELECT count(*) FROM control.data_publication WHERE dataset='authorizations'), 'results',(
      SELECT coalesce(json_agg(json_build_object('start',interval_start,'end',interval_end,
        'key',result_ref,'sha256',encode(digest,'hex')) ORDER BY interval_start),'[]')
      FROM control.replay_result WHERE request_id=:'request'))
    FROM control.pipeline_checkpoint c WHERE pipeline_id='authorizations_incremental_load'
      AND source_id='pg_source' AND partition_key='authorizations';
    """,
        request=request,
    )[0]


def wait_for_version(api, project, key, version, deadline):
    while time.monotonic() < deadline:
        history = {r["dag_run_id"]: r for r in api.runs(DAG) if r["run_type"] == "scheduled"}
        batches = sql(
            project,
            """
            SELECT to_json(batch_id) FROM control.poll_version
            WHERE source='pg_source' AND entity='authorizations' AND entity_key=:'key'
              AND version=:'version';
            """,
            key=key,
            version=version,
        )
        for row in sql(project, MANIFESTS) if batches else ():
            if row["batch"] == batches[0] and history.get(row["run"], {}).get("state") == "success":
                return row, history[row["run"]]
        time.sleep(8)
    raise TimeoutError(f"P05 no confirmó la versión ordinaria {version} del estímulo")


def exercise_source(api, project):
    key = "AUTH-DEMO-" + uuid4().hex
    actions = (
        """INSERT INTO payments.authorizations(authorization_id,card_id,merchant_id,amount,currency,status,occurred_at)
           SELECT :'key',card_id,merchant_id,amount,currency,'DECLINED',occurred_at
           FROM payments.authorizations WHERE deleted_at IS NULL ORDER BY authorization_id LIMIT 1""",
        "UPDATE payments.authorizations SET amount=amount+0.01 WHERE authorization_id=:'key'",
        "UPDATE payments.authorizations SET deleted_at=clock_timestamp() WHERE authorization_id=:'key'",
    )
    stimuli = []
    for version, action in enumerate(actions, start=1):
        (event,) = sql(
            project, action + " RETURNING to_json(updated_at);", database="source", key=key
        )
        row, run = wait_for_version(api, project, key, version, time.monotonic() + 360)
        stimuli.append(dict(version=version, event=event, window=row, run=run))
    first, second, tombstone = stimuli
    if datetime.fromisoformat(first["window"]["end"]) > datetime.fromisoformat(
        second["window"]["start"]
    ) or datetime.fromisoformat(second["window"]["end"]) > datetime.fromisoformat(
        tombstone["window"]["start"]
    ):
        raise ValueError(
            "El alta, el cambio y la baja no ocuparon los intervalos programados esperados"
        )
    return key, stimuli


def contiguous_intervals(rows):
    groups = []
    for row in rows:
        if not groups or datetime.fromisoformat(groups[-1][-1]["end"]) != datetime.fromisoformat(
            row["start"]
        ):
            groups.append([])
        groups[-1].append(row)
    return groups


def backfill(api, rows, request, deadline):
    def call(method, path="", **options):
        return (
            api.client.request(method, "/api/v2/backfills" + path, **options)
            .raise_for_status()
            .json()
        )

    begin, end = rows[0]["start"], rows[-1]["start"]
    body = dict(
        dag_id=DAG,
        from_date=begin,
        to_date=end,
        dag_run_conf={"request_id": request},
        reprocess_behavior="completed",
        max_active_runs=1,
        drain_dag=True,
    )
    planned = call("POST", "/dry_run", json=body)["backfills"]
    if [datetime.fromisoformat(row["logical_date"]) for row in planned] != [
        datetime.fromisoformat(row["start"]) for row in rows
    ]:
        raise ValueError("El plan nativo diverge de los intervalos autorizados")
    reference = str(call("POST", json=body)["id"])
    while time.monotonic() < deadline:
        executions = call("GET", f"/{reference}/dag_runs")["backfill_dag_runs"]
        if len(executions) != len(rows) or any(row["exception_reason"] for row in executions):
            raise ValueError("Airflow omitió un intervalo de backfill")
        if all(row["dag_run_state"] in {"success", "failed"} for row in executions):
            output = []
            for source, execution in zip(rows, executions, strict=True):
                run_id = execution["dag_run_id"]
                run = api.request("GET", run_path(DAG, run_id))
                if (
                    run["run_type"] != "backfill"
                    or run["conf"] != body["dag_run_conf"]
                    or any(
                        datetime.fromisoformat(run["data_interval_" + name])
                        != datetime.fromisoformat(source[name])
                        for name in ("start", "end")
                    )
                ):
                    raise ValueError("El historial de backfill difiere de la solicitud")
                states = tasks(api, DAG, run_id)
                if any(
                    states.get(name) != "skipped"
                    for name in ("read_confirmed_cursor", "commit_bronze", "emit_asset")
                ):
                    raise ValueError("El backfill ingresó a la ruta ordinaria")
                path = "/api/v2/dags" + run_path(DAG, run_id) + "/taskInstances"
                if states.get("record_replay_result") == "success":
                    manifest = task_value(api.client, path, "verify_frozen_manifest")
                    if manifest != {
                        "key": source["key"].removeprefix("s3://bronze/"),
                        "sha256": source["sha256"],
                    }:
                        raise ValueError("El backfill leyó un manifest diferente")
                    if task_value(api.client, path, "record_replay_result") != source["batch"]:
                        raise ValueError("El lote histórico difiere del aprobado")
                output.append(
                    dict(
                        run_id=run_id,
                        start=source["start"],
                        end=source["end"],
                        run_type=run["run_type"],
                        state=run["state"],
                        tasks=states,
                    )
                )
            drain_dags(api, [DAG], deadline)
            while not call("GET", f"/{reference}")["completed_at"]:
                if time.monotonic() >= deadline:
                    raise TimeoutError("El backfill terminó sin cierre registrado por Airflow")
                time.sleep(3)
            return dict(id=reference, runs=output)
        time.sleep(4)
    raise TimeoutError("Backfill P05 pendiente")


def asset_receipts(api):
    assets = (
        api.client.get("/api/v2/assets", params={"uri": "bronze.authorizations"})
        .raise_for_status()
        .json()
    )
    (asset,) = [row for row in assets["assets"] if row["uri"] == "bronze.authorizations"]
    result = (
        api.client.get("/api/v2/assets/events", params={"asset_id": asset["id"], "limit": 100})
        .raise_for_status()
        .json()
    )
    return {row["id"] for row in result["asset_events"]}


def observe(api, project):
    was_paused = api.request("GET", "/" + DAG)["is_paused"]
    good, missing = str(uuid4()), str(uuid4())
    try:
        api.pause(DAG, False)
        authorization, stimuli = exercise_source(api, project)
        next_run = api.request("GET", "/" + DAG)["next_dagrun_run_after"]
        rows = [item["window"] for item in stimuli[:2]]
        drain_dags(api, [DAG], time.monotonic() + 300)
        if len({r["sha256"] for r in rows}) != 2:
            raise ValueError("El escenario requiere dos manifests independientes")
        authorize(project, good, rows)
        before = status(project, good)
        events = asset_receipts(api)
        originals = [item["run"] for item in stimuli[:2]]
        record(
            "native-backfill-inputs", dict(project=project, inputs=rows, original_runs=originals)
        )
        requests = [
            backfill(api, group, good, time.monotonic() + 420)
            for group in contiguous_intervals(rows)
        ]
        success = {
            "ids": [request["id"] for request in requests],
            "runs": [run for request in requests for run in request["runs"]],
        }
        rejection = backfill(api, rows[1:], missing, time.monotonic() + 420)
        after = status(project, good)
        if (
            before["cursor"] != after["cursor"]
            or before["publications"] != after["publications"]
            or before["results"]
            or len(after["results"]) != 2
            or status(project, missing)["results"]
            or events != asset_receipts(api)
            or [row["state"] for row in success["runs"]] != ["success", "success"]
            or rejection["runs"][0]["tasks"].get("verify_frozen_manifest") != "failed"
        ):
            raise ValueError("El aislamiento o las pruebas positiva y negativa de P05 fallaron")
        return dict(
            status="PASS",
            project=project,
            authorization=authorization,
            stimuli=stimuli,
            next_run_after=next_run,
            inputs=rows,
            original_runs=originals,
            success=success,
            rejection=rejection,
            results=after["results"],
            unchanged_cursor=True,
            unchanged_publications=True,
            unchanged_asset_events=True,
        )
    finally:
        api.pause(DAG, was_paused)


def main():
    project = os.getenv("COMPOSE_PROJECT_NAME", "")
    if (
        not re.fullmatch(r"edep-test-[a-f0-9]{16}", project)
        or os.getenv("DEMO_SCHEDULES") != "true"
    ):
        raise ValueError("El backfill de prueba requiere un proyecto aislado con cron acelerado")
    with httpx.Client(base_url="http://127.0.0.1:8080", trust_env=False, timeout=20) as client:
        result = observe(Airflow(client), project)
    print(record("native-backfill", result).relative_to(ROOT))


if __name__ == "__main__":
    main()
