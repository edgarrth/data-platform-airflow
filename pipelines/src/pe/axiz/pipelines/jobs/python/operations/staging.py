"""P19. Sólo residuos de un escritor Parquet P22 finalizado y fuera de retención."""

import re
from contextlib import closing
from uuid import UUID, uuid5

from psycopg.types.json import Jsonb

from ..processing.plans import digest
from .lab_storage import client
from .reports import record

SCOPE = "P22_STAGING"
BUCKET = "format-lab"
PART = re.compile(r"(?:[A-Za-z0-9_-]+/)*part-[A-Za-z0-9._-]+\.parquet")


def prefix(experiment):
    return f"runs/{experiment.hex}/{uuid5(experiment, 'P22').hex}/parquet/_temporary/"


def candidates(storage, experiment, cutoff, protected):
    root = prefix(experiment)
    selected = []
    for page in storage.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=root):
        for item in page.get("Contents", []):
            key = item["Key"]
            if not key.startswith(root) or not PART.fullmatch(key[len(root) :]):
                continue
            if key in protected or item["LastModified"] >= cutoff:
                continue
            if len(selected) >= 100:
                raise ValueError("Inventario de staging superior al límite")
            selected.append(
                dict(
                    key=key,
                    etag=item["ETag"],
                    size=item["Size"],
                    modified=item["LastModified"].isoformat(),
                )
            )
    return sorted(selected, key=lambda row: row["key"])


def require_absent(storage, keys):
    from botocore.exceptions import ClientError

    for key in sorted(keys):
        try:
            storage.head_object(Bucket=BUCKET, Key=key)
        except ClientError as exc:
            if exc.response["ResponseMetadata"]["HTTPStatusCode"] != 404:
                raise
        else:
            raise ValueError("Objeto sustituido o todavía visible")


def verify_inventory(storage, experiment, approved, live):
    root = prefix(experiment)
    if len(approved) > 100 or any(
        not r["key"].startswith(root) or not PART.fullmatch(r["key"][len(root) :]) for r in approved
    ):
        raise ValueError("Inventario fuera del experimento")
    by_key = {row["key"]: row for row in approved}
    if not approved or len(by_key) != len(approved) or any(by_key.get(r["key"]) != r for r in live):
        raise ValueError("Inventario de staging incompatible")
    require_absent(storage, by_key.keys() - {r["key"] for r in live})
    return by_key


def remove(storage, experiment, approved, live):
    by_key = verify_inventory(storage, experiment, approved, live)
    for row in live:
        storage.delete_object(Bucket=BUCKET, Key=row["key"], IfMatch=row["etag"])
    require_absent(storage, by_key)
    return len(live)


def retention(db, run, conf):
    if set(conf) - {"scope", "experiment", "dry_run", "approval_id"} or conf.get("scope") != SCOPE:
        raise ValueError("Alcance de retención no permitido")
    dry = conf.get("dry_run", True)
    if type(dry) is not bool or dry == ("approval_id" in conf) or not db.autocommit:
        raise ValueError("Se requiere simulación o una aprobación independiente")
    experiment = UUID(conf["experiment"])
    approval = None if dry else UUID(conf["approval_id"])
    lock = (str(experiment),)
    if not db.execute("SELECT pg_try_advisory_lock(hashtextextended(%s,0))", lock).fetchone()[0]:
        raise ValueError("Experimento ocupado")
    try:
        with closing(client()) as storage:
            return execute(db, storage, run, experiment, approval)
    finally:
        db.execute("SELECT pg_advisory_unlock(hashtextextended(%s,0))", lock)


def execute(db, storage, run, experiment, approval):
    dry = approval is None
    prior = db.execute(
        "SELECT results FROM control.operation_report WHERE process='P19' AND run_id=%s", (run,)
    ).fetchone()
    if prior:
        if (prior[0].get("scope"), prior[0].get("experiment"), prior[0].get("approval_id")) != (
            SCOPE,
            str(experiment),
            str(approval) if approval else None,
        ):
            raise ValueError("Se reutilizó el identificador de otra operación")
        return prior[0]
    row = db.execute(
        """SELECT input_ref,result,sha256,clock_timestamp()-interval '90 days'
          FROM control.lab_experiment WHERE experiment=%s AND process='P22'
            AND finished_at<clock_timestamp()-interval '90 days'""",
        (experiment,),
    ).fetchone()
    if not row or digest([row[0], row[1]]) != row[2]:
        raise ValueError("P22 activo, reciente o sin evidencia íntegra")
    protected = {entry["key"] for entry in row[1]["parquet"]}
    base = prefix(experiment).removesuffix("_temporary/")
    if not protected or any(not k.startswith(base) or "/_temporary/" in k for k in protected):
        raise ValueError("Manifest Parquet ausente o heredado")

    def scan():
        return candidates(storage, experiment, row[3], protected)

    live = scan()
    report = dict(scope=SCOPE, experiment=str(experiment), dry_run=dry, deleted=0)
    if dry:
        report.update(inventory=live, inventory_sha256=digest(live).hex())
    else:
        claim = db.execute(
            """SELECT c.run_id,a.experiment,c.inventory,a.inventory_sha256
            FROM control.staging_retention_claim c JOIN control.staging_retention_approval a USING(approval_id)
            WHERE c.approval_id=%s""",
            (approval,),
        ).fetchone()
        if claim:
            if claim[:2] != (run, experiment):
                raise ValueError("Autorización ya utilizada")
            approved, sha = claim[2:]
            if digest(approved).hex() != sha:
                raise ValueError("Inventario de recuperación inválido")
        else:
            order = db.execute(
                """SELECT a.inventory_sha256,r.results
                FROM control.staging_retention_approval a JOIN control.operation_report r
                ON r.process='P19' AND r.run_id=a.dry_run_id
                WHERE a.approval_id=%s AND a.experiment=%s AND a.actor<>session_user
                AND a.valid_until>clock_timestamp() AND a.issued_at BETWEEN r.observed_at AND clock_timestamp() AND r.observed_at>clock_timestamp()-interval '24 hours'""",
                (approval, experiment),
            ).fetchone()
            if (
                not order
                or order[1].get("scope") != SCOPE
                or order[1].get("experiment") != str(experiment)
                or order[1].get("dry_run") is not True
            ):
                raise ValueError("Falta una autorización de staging válida")
            approved = order[1]["inventory"]
            if digest(approved).hex() != order[0]:
                raise ValueError("La autorización no corresponde al inventario")
            sha = order[0]
            verify_inventory(storage, experiment, approved, live)
            # La intención queda confirmada antes de la primera operación irreversible en S3.
            inserted = db.execute(
                """INSERT INTO control.staging_retention_claim(approval_id,run_id,inventory)
                SELECT approval_id,%s,%s FROM control.staging_retention_approval
                WHERE approval_id=%s AND valid_until>clock_timestamp() AND actor<>session_user""",
                (run, Jsonb(approved), approval),
            )
            if inserted.rowcount != 1:
                raise ValueError("Autorización caducada")
        count = remove(storage, experiment, approved, live)
        if scan():
            raise ValueError("Persisten residuos de staging")
        claimed_at = db.execute(
            "SELECT claimed_at FROM control.staging_retention_claim WHERE approval_id=%s",
            (approval,),
        ).fetchone()[0]
        report.update(
            recovered=claim is not None,
            claimed_at=claimed_at.isoformat(),
            approval_id=str(approval),
            deleted=count,
            already_absent=len(approved) - count,
            inventory_sha256=sha,
        )
    return record(db, "P19", run, report)
