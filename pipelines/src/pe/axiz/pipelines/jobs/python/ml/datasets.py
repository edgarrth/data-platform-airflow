"""Linaje inmutable para historia de riesgo, desde el seed hasta el corte de M01."""

import gzip
import hashlib
import json
from contextlib import closing
from pathlib import Path
from uuid import NAMESPACE_URL, uuid5

import boto3
import psycopg
from botocore.config import Config
from botocore.exceptions import ClientError
from psycopg.types.json import Jsonb

from ...spark import runtime
from ..bronze_paths import HISTORY_ROOTS
from ..processing.plans import digest

PREVIOUS = {
    "P06": (),
    "P07": (),
    "P09": ("P06",),
    "P27": ("P07",),
    "P16": ("P09", "P27"),
    "P26": ("P16",),
    "M01": ("P26",),
}
MODELS = {
    "credit": "credit_risk_scoring",
    "merchant": "merchant_risk_scoring",
    "fraud": "transaction_fraud_detection",
}
HORIZON = {"credit": 90, "merchant": 60, "fraud": 30}


def storage():
    cfg = runtime.config("ml_storage")
    return boto3.client(
        "s3",
        endpoint_url="http://rustfs:9000",
        region_name="us-east-1",
        aws_access_key_id=cfg["login"],
        aws_secret_access_key=cfg["password"],
        aws_session_token=cfg["extra"]["session_token"],
        config=Config(s3={"addressing_style": "path"}),
    )


def put(s3, bucket, prefix, raw, suffix):
    sha = hashlib.sha256(raw).hexdigest()
    key = f"{prefix}/{sha}/{suffix}"
    try:
        s3.put_object(Bucket=bucket, Key=key, Body=raw, IfNoneMatch="*")
    except ClientError as exc:
        if exc.response["ResponseMetadata"]["HTTPStatusCode"] != 412:
            raise
    ref = {"key": key, "sha256": sha, "bytes": len(raw)}
    fetch(s3, bucket, ref)
    return ref


def fetch(s3, bucket, ref):
    if not 0 < ref["bytes"] <= 64 * 1024 * 1024 or ".." in ref["key"]:
        raise ValueError("Referencia no permitida")
    with closing(s3.get_object(Bucket=bucket, Key=ref["key"])["Body"]) as stream:
        raw = stream.read(ref["bytes"] + 1)
    if len(raw) != ref["bytes"] or hashlib.sha256(raw).hexdigest() != ref["sha256"]:
        raise ValueError("Hash divergente")
    return raw


def verified_dataset(db, key):
    row = db.execute(
        "SELECT refs,manifest,checksum FROM ml_control.dataset WHERE dataset_id=%s", (key,)
    ).fetchone()
    if not row or digest([row[0], row[1]]) != row[2]:
        raise ValueError("Falta un corte de riesgo íntegro")
    return row[0], row[1]


def read(db, key):
    return verified_dataset(db, key)[1]


def resolve(db, step):
    seed = db.execute("SELECT seed_id FROM control.seed_manifest").fetchone()[0]
    refs = {"seed": seed, "version": 2 if step in ("P06", "P07") else 3}
    for parent in PREVIOUS[step]:
        key, _ = resolve(db, parent)
        read(db, key)
        refs[parent] = str(key)
    if step in ("P16", "P26", "M01"):
        with runtime.warehouse() as target:
            gold = target.execute("""SELECT g.release_id FROM ops.active_release a JOIN ops.gold_release g USING(publication_id)
             WHERE a.dataset='payments' AND g.status='CERTIFIED' AND a.release_id=g.release_id::text""").fetchone()
            if not gold:
                raise ValueError("Se requiere un corte Gold certificado")
            refs["gold_release_id"] = str(gold[0])
    return uuid5(NAMESPACE_URL, step + digest(refs).hex()), refs


def commit(db, step, key, refs, manifest):
    if (key, refs) != resolve(db, step):
        raise ValueError("Cambió el corte durante la ejecución")
    with db.transaction():
        db.execute(
            "INSERT INTO ml_control.dataset(dataset_id,step,refs,manifest,checksum) VALUES(%s,%s,%s,%s,%s)",
            (key, step, Jsonb(refs), Jsonb(manifest), digest([refs, manifest])),
        )
        db.execute(
            """INSERT INTO control.metadata_outbox(event_id,entity_key,event_type,payload)
          VALUES(%s,%s,'ML_DATASET',%s)""",
            (key, step, Jsonb(dict(dataset_id=str(key), step=step))),
        )


def source(step, seed):
    if step == "P06":
        cfg = runtime.config("PG_SOURCE")
        with psycopg.connect(
            host=cfg["host"],
            dbname=cfg["schema"],
            user=cfg["login"],
            password=cfg["password"],
            connect_timeout=10,
        ) as db:
            db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            counts = db.execute(
                "SELECT counts FROM payments.risk_seed WHERE seed_id=%s", (seed,)
            ).fetchone()[0]
            rows = db.execute("""SELECT observation,outcome FROM payments.credit_exposure_history JOIN payments.credit_installments USING(source_id)
            UNION ALL SELECT observation,outcome FROM payments.merchant_obligations ORDER BY 1""")
            values = [dict(**obs, outcome=result) for obs, result in rows]
            if len(values) != counts["credit"] + counts["merchant"]:
                raise ValueError("Corte relacional parcial")
            return values
    from pymongo import MongoClient

    with MongoClient(
        "mongo-source",
        27017,
        username="source_poll",
        password=Path("/run/secrets/mongo_poll").read_text().strip(),
        authSource="source_disputes",
        directConnection=True,
        serverSelectionTimeoutMS=8000,
    ) as mongo:
        rows = list(mongo.source_disputes.fraud_investigations.find({}, {"_id": 0}).sort("_id", 1))
        if not rows:
            raise ValueError("Sin investigaciones")
        return rows


def run(step):
    from ..processing.plans import submit

    with runtime.control() as db:
        key, refs = resolve(db, step)
        db.execute("SELECT pg_advisory_lock(hashtextextended(%s,0))", (str(key),))
        if db.execute("SELECT 1 FROM ml_control.dataset WHERE dataset_id=%s", (key,)).fetchone():
            read(db, key)
            return str(key)
        if step in ("P06", "P07"):
            data = source(step, refs["seed"])
            raw = gzip.compress(
                json.dumps(data, sort_keys=True, separators=(",", ":")).encode(), mtime=0
            )
            with closing(runtime.storage()) as s3:
                obj = put(s3, "bronze", HISTORY_ROOTS[step], raw, "raw.json.gz")
            commit(db, step, key, refs, dict(object=obj, count=len(data)))
        elif step == "P26":
            from .governance import certify_history

            parents, result = verified_dataset(db, refs["P16"])
            result["catalog"] = certify_history(db, parents, result)
            commit(db, step, key, refs, result)
        else:
            submit(str(key), operation=step)
            read(db, key)
        return str(key)
