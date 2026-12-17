"""Publicación inmutable del inventario de operación por ejecución de O01."""

import csv
import hashlib
import io
import json
from contextlib import closing

from botocore.exceptions import ClientError

BUCKET = "artifacts"
COLUMNS = (
    "dag_id",
    "mesh",
    "owners",
    "is_paused",
    "schedule",
    "next_run",
    "run_id",
    "run_type",
    "queued_at",
    "started_at",
    "ended_at",
    "technical_state",
    "inventory_issue_codes",
    "url",
)


def table(snapshot):
    for dag, info in sorted(snapshot["dags"].items()):
        latest = next(iter(info["history"]), {})
        for mesh in info["meshes"]:
            yield (
                dag,
                mesh,
                ", ".join(info["owners"]),
                info["paused"],
                info["schedule"],
                info["next_run"],
                latest.get("dag_run_id"),
                latest.get("run_type"),
                latest.get("queued_at"),
                latest.get("start_date"),
                latest.get("end_date"),
                latest.get("state"),
                ", ".join(info.get("issues", ())),
                latest.get("url") or info["url"],
            )
    for dag in snapshot.get("missing_registered_dags", ()):
        row = dict(dag_id=dag, inventory_issue_codes="MISSING_IN_AIRFLOW")
        yield tuple(row.get(column) for column in COLUMNS)


def cell(value):
    if isinstance(value, str) and (
        value.startswith(("\t", "\r", "\n")) or value.lstrip().startswith(("=", "+", "-", "@"))
    ):
        return "'" + value
    return value


def encode_csv(rows):
    stream = io.StringIO(newline="")
    writer = csv.writer(stream, lineterminator="\n")
    writer.writerow(COLUMNS)
    writer.writerows(tuple(map(cell, row)) for row in rows)
    return stream.getvalue().encode()


def preserve(s3, key, raw, mime):
    try:
        s3.put_object(Bucket=BUCKET, Key=key, Body=raw, ContentType=mime, IfNoneMatch="*")
    except ClientError as exc:
        if exc.response["ResponseMetadata"]["HTTPStatusCode"] != 412:
            raise
    with closing(s3.get_object(Bucket=BUCKET, Key=key)["Body"]) as body:
        if body.read(len(raw) + 1) != raw:
            raise ValueError("La copia de operación tiene un contenido divergente")
    return dict(uri=f"s3://{BUCKET}/{key}", sha256=hashlib.sha256(raw).hexdigest())


def read(db, run):
    row = db.execute(
        "SELECT results FROM control.operation_report WHERE process='O01_SNAPSHOT' AND run_id=%s",
        (run,),
    ).fetchone()
    return row[0] if row else None


def lock_inventory(db, run):
    db.execute(
        "SELECT pg_advisory_xact_lock(hashtextextended(%s,0))", ("edep.o01.inventory:" + run,)
    )


def publish(s3, snapshot):
    rows = list(table(snapshot))
    identity = hashlib.sha256(snapshot["run_id"].encode()).hexdigest()
    prefix = "operations/mesh/" + identity
    index = preserve(
        s3,
        prefix + "/inventory.json",
        json.dumps(snapshot, sort_keys=True, ensure_ascii=False, allow_nan=False).encode(),
        "application/json",
    )
    export = preserve(s3, prefix + "/inventory.csv", encode_csv(rows), "text/csv")
    print(" | ".join(COLUMNS))
    for values in rows:
        print(" | ".join(repr(v) if v is not None else "" for v in values))
    return dict(json=index, csv=export, rows=len(rows), as_of=snapshot["as_of"])
