"""Ejecuta la simulación, el rechazo y la retención aprobada de P19."""

import os
import re
import time
from uuid import uuid4

import httpx

from scripts.coordinated_backup import drain_dags
from scripts.demo import Airflow
from scripts.evidence import ROOT, record
from scripts.mesh_demo import run_path, tasks
from scripts.native_backfill import sql

RETENTION = "data_retention_maintenance"
RECOVERY = "pipeline_recovery"
SCOPE = "UNSTARTED_GOLD"


def run(api, dag, conf, expected):
    identity = api.run(dag, conf)
    path = run_path(dag, identity)
    deadline = time.monotonic() + 220
    while time.monotonic() < deadline:
        row = api.request("GET", path)
        if row["state"] in {"failed", "success"}:
            if row["run_type"] != "manual" or row["state"] != expected:
                raise ValueError(dag + " terminó en un estado inesperado")
            return dict(id=identity, state=row["state"], tasks=tasks(api, dag, identity))
        time.sleep(3)
    raise TimeoutError(dag + " no llegó a un estado terminal")


def recover_claim(api, project):
    candidate, attempt = str(uuid4()), str(uuid4())
    sql(
        project,
        """
        INSERT INTO control.sftp_observation
          (source_id,remote_path,observation_generation,dataset_id,route_policy,expected_window,
           size_bytes,remote_mtime,first_seen_at,last_observed_at,last_changed_at,last_counted_at,
           stable_observation_count,status,claim_owner,lease_until,fence_version,candidate_id,
           attempt_id,deadline_at)
        VALUES ('sftp_settlements','/inbound/settlements_20000101_recovery-'||:'candidate'||'.csv',
           1,'settlements','event',date '2000-01-01',100,1,now(),now(),now(),now(),2,'CLAIMED',
           'recovery-trial',now()-interval '1 minute',4,:'candidate',:'attempt',now()+interval '1 hour');
        """,
        candidate=candidate,
        attempt=attempt,
    )
    checkpoint = """
        SELECT to_json(encode(sha256(coalesce(jsonb_agg(to_jsonb(c) ORDER BY
               pipeline_id,source_id,partition_key),'[]')::text::bytea),'hex'))
        FROM control.pipeline_checkpoint c;
    """
    before = sql(project, checkpoint)
    recovery = run(api, RECOVERY, {}, "success")
    (after,) = sql(
        project,
        """
        SELECT json_build_object('status',status,'fence',fence_version,'unclaimed',
               claim_owner IS NULL AND attempt_id IS NULL AND lease_until IS NULL)
        FROM control.sftp_observation WHERE candidate_id=:'candidate';
        """,
        candidate=candidate,
    )
    if (
        recovery["tasks"].get("reconcile_durable_state") != "success"
        or after != {"status": "OBSERVED", "fence": 5, "unclaimed": True}
        or sql(project, checkpoint) != before
    ):
        raise ValueError("P20 no recuperó el lease vencido conservando los checkpoints")
    return dict(run=recovery, observation=after, checkpoints_sha256=before[0])


def observe(api, project):
    protected, expired, approval = (str(uuid4()) for _ in range(3))
    candidates = sql(
        project,
        """
        INSERT INTO control.gold_candidate
          (release_id,reconciliation_id,silver,input_hash,retention_created_at,build_started_at)
        SELECT marker,existing.reconciliation_id,existing.silver,sha256(marker::text::bytea),
               now()-interval '92 days',CASE WHEN marker=:'protected'::uuid THEN now() END
        FROM (SELECT reconciliation_id,silver FROM control.gold_candidate
              WHERE built_at IS NOT NULL ORDER BY built_at DESC LIMIT 1) existing
        CROSS JOIN unnest(ARRAY[:'expired'::uuid,:'protected'::uuid]) marker
        RETURNING to_json(release_id);
        """,
        expired=expired,
        protected=protected,
    )
    if set(candidates) != {expired, protected}:
        raise ValueError("Se requiere una publicación Gold construida para ensayar la retención")

    def report(identity):
        (result,) = sql(
            project,
            "SELECT results FROM control.operation_report WHERE process='P19' AND run_id=:'run'",
            run=identity,
        )
        return result

    def remaining():
        return set(
            sql(
                project,
                "SELECT to_json(release_id) FROM control.gold_candidate WHERE release_id IN (:'expired',:'protected')",
                expired=expired,
                protected=protected,
            )
        )

    dags = (RETENTION, RECOVERY)
    paused = [dag for dag in dags if api.request("GET", "/" + dag)["is_paused"]]
    try:
        for dag in paused:
            api.pause(dag, False)
        denied = run(
            api, RETENTION, dict(scope=SCOPE, dry_run=False, approval_id=approval), "failed"
        )
        preview = run(api, RETENTION, dict(scope=SCOPE, dry_run=True), "success")
        inventory = report(preview["id"])
        if (
            denied["tasks"].get("apply_policy") != "failed"
            or preview["tasks"].get("apply_policy") != "skipped"
            or remaining() != {expired, protected}
            or inventory["deleted"] != 0
            or [item["release_id"] for item in inventory["inventory"]] != [expired]
        ):
            raise ValueError(
                "P19 no aisló el candidato vencido o la simulación modificó el inventario"
            )
        sql(
            project,
            """
            SET SESSION AUTHORIZATION operations_approver;
            INSERT INTO control.maintenance_retention_approval
              (approval_id,scope,dry_run_id,inventory_sha256,valid_until)
            VALUES (:'approval','UNSTARTED_GOLD',:'run',:'sha',now()+interval '1 hour');
            """,
            approval=approval,
            run=preview["id"],
            sha=inventory["inventory_sha256"],
        )
        cleaned = run(
            api, RETENTION, dict(scope=SCOPE, dry_run=False, approval_id=approval), "success"
        )
        result = report(cleaned["id"])
        if (
            result["deleted"] != 1
            or result["approval_id"] != approval
            or remaining() != {protected}
        ):
            raise ValueError("La retención no coincide con el inventario autorizado")
        return dict(
            status="PASS",
            project=project,
            denied=denied,
            preview=preview,
            applied=cleaned,
            receipt=result,
            protected=protected,
            expired=expired,
            recovery=recover_claim(api, project),
        )
    finally:
        if paused:
            drain_dags(api, paused, time.monotonic() + 90)


def main():
    project = os.getenv("COMPOSE_PROJECT_NAME", "")
    if not re.fullmatch(r"edep-test-[a-f0-9]{16}", project):
        raise ValueError("El ensayo de retención requiere un proyecto aislado")
    with httpx.Client(base_url="http://127.0.0.1:8080", trust_env=False, timeout=20) as client:
        result = observe(Airflow(client), project)
    print(record("retention-trial", result).relative_to(ROOT))


if __name__ == "__main__":
    main()
