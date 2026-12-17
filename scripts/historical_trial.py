"""Comprueba una corrección SCD2 de comercios desde PostgreSQL hasta Semantic."""

import os
import re
import time
from datetime import datetime, timedelta
from uuid import uuid4

import httpx

from scripts.demo import Airflow
from scripts.evidence import ROOT, record
from scripts.financial_trial import STAGES
from scripts.master_checks import task_value
from scripts.mesh_demo import run_path, tasks
from scripts.native_backfill import sql

P18 = "historical_reprocessing"
P09 = "reference_data_processing"
CDC = "cdc.pg.source.payments.merchants"
ACTIVE = """
SELECT json_build_object('gold',gold_release_id,'semantic',semantic_release_id)
FROM semantic.release_context;
"""
MERCHANT = """
SELECT json_build_object('id',d.payload->>'merchant_id','name',d.payload->>'name_synthetic',
 'start',d.payload->>'valid_from','effective',(d.payload->>'valid_from')::timestamptz+interval '1 minute')
FROM gold_store.projection d
WHERE release_id=:'gold' AND dataset='dim_merchant' AND (payload->>'is_current')::boolean
 AND EXISTS (SELECT FROM gold_store.projection p WHERE p.release_id=d.release_id
    AND p.dataset='fct_payments' AND p.payload->>'merchant_id'=d.payload->>'merchant_id'
    AND (p.payload->>'occurred_at')::timestamptz>(d.payload->>'valid_from')::timestamptz+interval '1 minute')
ORDER BY d.payload->>'merchant_id' LIMIT 1;
"""


def active(project):
    (row,) = sql(project, ACTIVE, database="warehouse")
    return row


def history(project, gold, merchant):
    return sql(
        project,
        """
        SELECT json_build_object('name',payload->>'name_synthetic','from',payload->>'valid_from',
                  'until',payload->>'valid_to','current',(payload->>'is_current')::boolean)
        FROM gold_store.projection WHERE release_id=:'gold' AND dataset='dim_merchant'
          AND payload->>'merchant_id'=:'merchant' ORDER BY payload->>'valid_from';
        """,
        database="warehouse",
        gold=gold,
        merchant=merchant,
    )


def wait_window(project, merchant, event, deadline):
    from pe.axiz.pipelines.jobs.python.streaming.reconcile import digest

    fingerprint = digest(CDC, {"merchant_id": merchant}).hex()
    while time.monotonic() < deadline:
        windows = sql(
            project,
            """
            SELECT to_json(w.window_id) FROM control.stream_window w
            JOIN control.cdc_validation v USING(window_id)
            JOIN control.stream_delivery d ON d.window_id=w.window_id
            JOIN control.cdc_change c ON (c.generation,c.topic,c.partition_id,c.kafka_offset)=
                (d.generation,d.topic,d.partition_id,d.kafka_offset)
            JOIN control.transport_outbox o ON o.window_id=w.window_id
            WHERE w.dataset=:'topic' AND w.closed_at>=:'event' AND o.dispatched_at IS NOT NULL
              AND v.emitted_at IS NOT NULL AND v.accepted+v.duplicates=w.record_count
              AND (v.comparison='MATCH' OR v.snapshot_records=0) AND c.operation='u'
              AND c.business_key_sha256=decode(:'fingerprint','hex')
            GROUP BY w.window_id;
            """,
            topic=CDC,
            event=event,
            fingerprint=fingerprint,
        )
        if len(windows) == 1:
            return windows[0]
        if windows:
            raise ValueError("Más de una ventana contiene la corrección histórica")
        time.sleep(10)
    raise TimeoutError("La corrección SCD2 sigue pendiente de reconciliación CDC")


def run(api, conf, expected, deadline):
    key = api.run(P18, conf)
    path = run_path(P18, key)
    while time.monotonic() < deadline:
        row = api.request("GET", path)
        if row["state"] in {"success", "failed"}:
            if row["state"] != expected or row["run_type"] != "manual":
                raise ValueError("Estado inesperado en el reproceso manual de P18")
            return dict(
                id=key, state=row["state"], run_type=row["run_type"], tasks=tasks(api, P18, key)
            )
        time.sleep(5)
    raise TimeoutError("Pendiente el reproceso manual de P18")


def observe(api, project):
    dags = {P18, *(dag for stage in STAGES for dag in stage if dag != "settlement_export")}
    paused = {dag: api.request("GET", "/" + dag)["is_paused"] for dag in sorted(dags)}
    before = active(project)
    (merchant,) = sql(project, MERCHANT, database="warehouse", gold=before["gold"])
    oracle = history(project, before["gold"], merchant["id"])
    name = merchant["name"] + " revisión histórica"
    effective = datetime.fromisoformat(merchant["effective"])
    request = str(uuid4())
    conf = dict(
        dataset="merchants",
        start=effective.isoformat(),
        end=(effective + timedelta(days=1)).isoformat(),
    )
    try:
        api.pause(P09, True)
        for dag in (P18, *STAGES[0]):
            api.pause(dag, False)
        (event,) = sql(
            project,
            """
            UPDATE payments.merchants SET name_synthetic=:'name',effective_at=:'effective'
             WHERE merchant_id=:'merchant' RETURNING to_json(updated_at);
            """,
            database="source",
            merchant=merchant["id"],
            name=name,
            effective=effective.isoformat(),
        )
        window = wait_window(project, merchant["id"], event, time.monotonic() + 2600)
        denial = run(
            api,
            {**conf, "mode": "publish", "request_id": request},
            "failed",
            time.monotonic() + 240,
        )
        if denial["tasks"].get("build_replay_plan") != "failed" or active(project) != before:
            raise ValueError("El intento sin autorización alteró la publicación vigente")
        preview = run(api, {**conf, "mode": "dry_run"}, "success", time.monotonic() + 240)
        path = "/api/v2/dags" + run_path(P18, preview["id"]) + "/taskInstances"
        fingerprint = task_value(api.client, path, "execute_and_verify")["bronze_cut"]
        sql(
            project,
            """
            SET SESSION AUTHORIZATION operations_approver;
            INSERT INTO control.historical_publication_approval
             (request_id,dataset,interval_start,interval_end,previous_gold,bronze_cut,merchant_window,valid_until)
            VALUES (:'request','merchants',:'start',:'end',:'gold',decode(:'sha','hex'),:'window',clock_timestamp()+interval '6 hours');
            """,
            start=conf["start"],
            end=conf["end"],
            gold=before["gold"],
            sha=fingerprint,
            window=window,
            request=request,
        )
        for dag in sorted(dags):
            api.pause(dag, False)
        approved = run(
            api,
            {**conf, "mode": "publish", "request_id": request},
            "success",
            time.monotonic() + 5400,
        )
        after = active(project)
        modified = history(project, after["gold"], merchant["id"])
        old = history(project, before["gold"], merchant["id"])
        semantic = sql(
            project,
            """
            SET ROLE semantic_reader;
            SELECT to_json(merchant_label) FROM semantic.merchant_directory WHERE merchant_id=:'merchant';
            """,
            database="warehouse",
            merchant=merchant["id"],
        )
        receipt = sql(
            project,
            "SELECT results FROM control.operation_report WHERE process='P18' AND run_id=:'run'",
            run=approved["id"],
        )
        if (
            before["gold"] == after["gold"]
            or before["semantic"] == after["semantic"]
            or old != oracle
            or len(modified) != len(oracle) + 1
            or [row["name"] for row in modified[:-1]] != [row["name"] for row in oracle]
            or modified[-1]["name"] != name
            or not modified[-1]["current"]
            or sum(row["current"] for row in modified) != 1
            or datetime.fromisoformat(modified[-1]["from"]) != effective
            or datetime.fromisoformat(modified[-2]["until"]) != effective
            or len(receipt) != 1
            or receipt[0]["request_id"] != request
            or (receipt[0]["gold"], receipt[0]["semantic"]) != (after["gold"], after["semantic"])
            or semantic != [name]
        ):
            raise ValueError("La publicación histórica y el oráculo SCD2 divergen")
        return dict(
            status="PASS",
            project=project,
            event=event,
            window=window,
            before=before,
            after=after,
            denial=denial,
            preview=preview,
            approved=approved,
            receipt=receipt[0],
            merchant=merchant["id"],
            original=old,
            corrected=modified,
        )
    finally:
        for dag, state in paused.items():
            api.pause(dag, state)


def main():
    project = os.getenv("COMPOSE_PROJECT_NAME", "")
    if (
        not re.fullmatch(r"edep-test-[a-f0-9]{16}", project)
        or os.getenv("DEMO_SCHEDULES") != "true"
    ):
        raise ValueError("El reproceso de prueba requiere un proyecto aislado con cron acelerado")
    with httpx.Client(base_url="http://127.0.0.1:8080", trust_env=False, timeout=20) as client:
        result = observe(Airflow(client), project)
    print(record("historical-trial", result).relative_to(ROOT))


if __name__ == "__main__":
    main()
