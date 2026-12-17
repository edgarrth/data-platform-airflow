"""P19 mantiene inventarios aprobables de candidatos y logs terminados."""

import hashlib
import os
import re
import stat
from contextlib import closing
from datetime import UTC, datetime, timedelta
from pathlib import Path
from urllib.parse import quote
from uuid import UUID

from pe.axiz.data_engineering.operations.airflow_api import reader

from ..processing.plans import digest

SCOPES = {"UNSTARTED_GOLD", "AIRFLOW_LOGS", "ORPHAN_OPERATION_OBJECTS"}
NAME = re.compile(r"[A-Za-z0-9_.:+-]{1,250}")
LOG = re.compile(
    r"dag_id=(?P<dag>[A-Za-z0-9_.+-]{1,250})/run_id=(?P<run>[A-Za-z0-9_.:+-]{1,250})"
    r"/task_id=[A-Za-z0-9_.+-]{1,250}/(?:map_index=[0-9]+/)?attempt=[0-9]+\.log"
)


def base_logs():
    from airflow.configuration import conf

    return Path(conf.get("logging", "base_log_folder")).resolve(strict=True)


def terminal(api, dag, run, cutoff, *, preserve_latest=False):
    path = f"/api/v2/dags/{quote(dag, safe='')}/dagRuns"
    response = api.get(path + "/" + quote(run, safe=""))
    if response.status_code == 404:
        return False
    row = response.raise_for_status().json()
    eligible = (
        row["state"] in ("success", "failed")
        and row["end_date"]
        and datetime.fromisoformat(row["end_date"]) < cutoff
    )
    if not eligible or not preserve_latest:
        return eligible
    result = (
        api.get(
            path,
            params={"state": ["success", "failed"], "order_by": "-end_date", "limit": 1},
        )
        .raise_for_status()
        .json()["dag_runs"]
    )
    return bool(
        result
        and result[0]["end_date"]
        and datetime.fromisoformat(result[0]["end_date"]) > datetime.fromisoformat(row["end_date"])
    )


def file_fingerprint(base, ref, cutoff):
    if not LOG.fullmatch(ref):
        raise ValueError("Ruta de log fuera de la política")
    path = base / ref
    if path.resolve() != path:
        raise ValueError("El log contiene un enlace")
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        return None
    with os.fdopen(fd, "rb") as stream:
        before = os.fstat(stream.fileno())
        if (
            not stat.S_ISREG(before.st_mode)
            or before.st_nlink != 1
            or before.st_mtime >= cutoff.timestamp()
        ):
            raise ValueError("El log dejó de ser elegible")
        sha = hashlib.file_digest(stream, "sha256").hexdigest()
    after = path.lstat()
    identity = ("st_dev", "st_ino", "st_size", "st_mtime_ns", "st_ctime_ns")
    if tuple(getattr(before, k) for k in identity) != tuple(getattr(after, k) for k in identity):
        raise ValueError("El log cambió durante la lectura")
    return dict(
        path=ref,
        sha256=sha,
        bytes=before.st_size,
        modified_ns=before.st_mtime_ns,
        changed_ns=before.st_ctime_ns,
        device=before.st_dev,
        inode=before.st_ino,
    )


def old_logs(db, base, cutoff):
    rows = db.execute(
        """SELECT dag_id,run_id FROM (
             SELECT dag_id,run_id,finished_at,state,
                    rank() OVER(PARTITION BY dag_id ORDER BY finished_at DESC) recent
             FROM control.mesh_run WHERE finished_at IS NOT NULL AND state IN ('success','failed')
           ) r WHERE recent>1 AND finished_at<%s
           ORDER BY finished_at,dag_id,run_id LIMIT 100""",
        (cutoff,),
    ).fetchall()
    items = []
    with reader() as api:
        for dag, run in rows:
            if not NAME.fullmatch(dag) or not NAME.fullmatch(run):
                continue
            folder = base / f"dag_id={dag}" / f"run_id={run}"
            paths = sorted(folder.glob("task_id=*/**/attempt=*.log"))
            if paths and terminal(api, dag, run, cutoff, preserve_latest=True):
                for path in paths:
                    ref = path.relative_to(base).as_posix()
                    if not LOG.fullmatch(ref):
                        continue
                    row = file_fingerprint(base, ref, cutoff)
                    if row:
                        items.append(row)
                    if len(items) == 100:
                        return items
    return items


def remove_logs(base, cutoff, items):
    count = 0
    with reader() as api:
        verified = set()
        for approved in items:
            ref = approved["path"]
            match = LOG.fullmatch(ref)
            if not match:
                raise ValueError("Ruta aprobada fuera de la política")
            pair = match["dag"], match["run"]
            if pair not in verified:
                if not terminal(api, *pair, cutoff, preserve_latest=True):
                    raise ValueError("La ejecución volvió a estar activa o es la última terminada")
                verified.add(pair)
            current = file_fingerprint(base, ref, cutoff)
            if current is None:
                continue
            if current != approved:
                raise ValueError("El log actual difiere del inventario autorizado")
            (base / ref).unlink()
            count += 1
    return count


def orphan_ref(s3, run, name, cutoff):
    from botocore.exceptions import ClientError

    from .snapshots import BUCKET

    if name not in ("inventory.json", "inventory.csv") or not NAME.fullmatch(run):
        raise ValueError("Identidad de artefacto de operación inválida")
    key = f"operations/mesh/{hashlib.sha256(run.encode()).hexdigest()}/{name}"
    try:
        metadata = s3.head_object(Bucket=BUCKET, Key=key)
    except ClientError as exc:
        if exc.response["ResponseMetadata"]["HTTPStatusCode"] != 404:
            raise
        return None
    if metadata["LastModified"] >= cutoff:
        raise ValueError("El artefacto es reciente")
    return dict(
        run_id=run, name=name, key=key, etag=metadata["ETag"], bytes=metadata["ContentLength"]
    )


def unpublished(db, run, cutoff):
    return db.execute(
        """SELECT 1 FROM control.operation_report r
           WHERE r.process='O01_SNAPSHOT' AND r.run_id=%s AND r.observed_at<%s
             AND NOT EXISTS (SELECT FROM control.operation_report p
                 WHERE p.process='O01_PUBLICATION' AND p.run_id=r.run_id)""",
        (run, cutoff),
    ).fetchone()


def old_orphans(db, cutoff):
    from ...spark.runtime import storage

    dag = "mesh_operations_control"
    candidates = db.execute(
        """SELECT r.run_id FROM control.operation_report r JOIN control.mesh_run m
           ON m.dag_id=%s AND m.run_id=r.run_id
           WHERE r.process='O01_SNAPSHOT' AND r.observed_at<%s AND m.state='failed'
             AND NOT EXISTS (SELECT FROM control.operation_report p
                 WHERE p.process='O01_PUBLICATION' AND p.run_id=r.run_id)
           ORDER BY r.observed_at,r.run_id LIMIT 50""",
        (dag, cutoff),
    ).fetchall()
    with reader() as api, closing(storage("retention_storage")) as s3:
        return [
            ref
            for (run,) in candidates
            if terminal(api, dag, run, cutoff)
            for name in ("inventory.json", "inventory.csv")
            if (ref := orphan_ref(s3, run, name, cutoff)) is not None
        ]


def remove_orphans(db, cutoff, items):
    from ...spark.runtime import storage
    from .snapshots import BUCKET, lock_inventory

    count = 0
    with reader() as api, closing(storage("retention_storage")) as s3:
        for item in items:
            run = item["run_id"]
            with db.transaction():
                lock_inventory(db, run)
                if not unpublished(db, run, cutoff) or not terminal(
                    api, "mesh_operations_control", run, cutoff
                ):
                    raise ValueError(
                        "El inventario de operación ya está publicado o la ejecución cambió"
                    )
                current = orphan_ref(s3, run, item["name"], cutoff)
                if current is None:
                    continue
                if current != item:
                    raise ValueError("El artefacto difiere de su inventario autorizado")
                s3.delete_object(Bucket=BUCKET, Key=current["key"], IfMatch=current["etag"])
                if orphan_ref(s3, run, item["name"], cutoff) is not None:
                    raise ValueError("El artefacto sigue presente")
                count += 1
    return count


def execute(db, run, conf):
    from .reports import record

    scope, dry = conf.get("scope"), conf.get("dry_run", True)
    if (
        set(conf) - {"scope", "dry_run", "approval_id"}
        or scope not in SCOPES
        or type(dry) is not bool
        or dry == ("approval_id" in conf)
    ):
        raise ValueError("Se requiere simulación o aprobación del inventario")
    approval = None if dry else UUID(conf["approval_id"])
    prior = db.execute(
        "SELECT results FROM control.operation_report WHERE process='P19' AND run_id=%s", (run,)
    ).fetchone()
    if prior:
        result = prior[0]
        if (result.get("scope"), result.get("approval_id")) != (
            scope,
            str(approval) if approval else None,
        ):
            raise ValueError("La ejecución pertenece a otro inventario")
        return result
    cutoff = datetime.now(UTC) - timedelta(days=90)
    result = dict(scope=scope, dry_run=dry, deleted=0)
    if dry:
        if scope == "UNSTARTED_GOLD":
            rows = db.execute(
                """SELECT release_id,encode(input_hash,'hex') FROM control.gold_candidate g
                   WHERE control.retirable_gold(g) ORDER BY retention_created_at,release_id LIMIT 100"""
            ).fetchall()
            inventory = [dict(release_id=str(key), input_hash=sha) for key, sha in rows]
        elif scope == "AIRFLOW_LOGS":
            inventory = old_logs(db, base_logs(), cutoff)
        else:
            inventory = old_orphans(db, cutoff)
        result.update(inventory=inventory, inventory_sha256=digest(inventory).hex())
    elif scope == "UNSTARTED_GOLD":
        with db.transaction():
            deleted = db.execute(
                "SELECT control.prune_unstarted_gold(%s,%s)", (approval, run)
            ).fetchone()[0]
            return record(db, "P19", run, dict(result, deleted=deleted, approval_id=str(approval)))
    else:
        items = db.execute(
            "SELECT control.claim_maintenance_retention(%s,%s,%s)", (approval, run, scope)
        ).fetchone()[0]
        if scope == "AIRFLOW_LOGS":
            deleted = remove_logs(base_logs(), cutoff, items)
        else:
            deleted = remove_orphans(db, cutoff, items)
        result.update(
            deleted=deleted, already_absent=len(items) - deleted, approval_id=str(approval)
        )
    return record(db, "P19", run, result)
