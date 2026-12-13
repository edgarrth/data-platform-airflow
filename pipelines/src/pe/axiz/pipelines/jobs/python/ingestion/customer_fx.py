"""Operaciones de P08 con metadatos pequeños entre tareas y cuerpos raw en RustFS."""

import hashlib
import json
from contextlib import closing
from datetime import UTC, datetime
from uuid import uuid4
from zoneinfo import ZoneInfo

from botocore.exceptions import ClientError

from ..bronze_paths import BATCH_ROOTS
from . import bronze
from .reference_api import ROUTES, ContractError, pages

BUCKET = "bronze"


def prefix(window):
    day = datetime.fromisoformat(window["until"]).astimezone(ZoneInfo("America/Lima")).date()
    return (
        f"{BATCH_ROOTS['customer_fx']}/business_date={day}/batch_id={window['batch_id']}/"
        f"attempt_id={window['attempt_id']}/"
    )


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def load(s3, window, ref, *, limit=2**20):
    base = f"s3://{BUCKET}/" + prefix(window)
    if not ref["uri"].startswith(base):
        raise ContractError("Referencia ajena al intento")
    key = ref["uri"].removeprefix(f"s3://{BUCKET}/")
    with closing(s3.get_object(Bucket=BUCKET, Key=key)["Body"]) as body:
        data = body.read(limit + 1)
    if len(data) > limit or hashlib.sha256(data).hexdigest() != ref["sha256"]:
        raise ContractError("Objeto no íntegro")
    return data


def store(s3, window, suffix, data):
    key = prefix(window) + suffix
    ref = {
        "uri": f"s3://{BUCKET}/{key}",
        "sha256": hashlib.sha256(data).hexdigest(),
        "bytes": len(data),
    }
    try:
        s3.put_object(
            Bucket=BUCKET, Key=key, Body=data, IfNoneMatch="*", ContentType="application/json"
        )
    except ClientError as error:
        if error.response["ResponseMetadata"]["HTTPStatusCode"] != 412:
            raise
    if load(s3, window, ref) != data:
        raise ContractError("Contenido divergente tras la carga")
    return ref


def extract(conn, client, s3, window, route):
    if window["committed"]:
        return {"route": route, "committed": True}
    bronze.renew(conn, window)
    started = datetime.now(UTC)
    attempt = uuid4().hex
    parts = []
    retries = count = 0
    for number, page in enumerate(pages(client, route, window)):
        bronze.renew(conn, window)
        ref = store(s3, window, f"{route}/{attempt}/part-{number:05}.json", page.raw)
        parts.append({**ref, "count": page.count})
        count += page.count
        retries += page.retries
    record = {
        "route": route,
        "parts": parts,
        "count": count,
        "retries": retries,
        "start": started.isoformat(),
        "end": datetime.now(UTC).isoformat(),
        "pages": len(parts),
    }
    return store(s3, window, f"{route}/{attempt}/index.json", encode(record))


def verify(conn, s3, window, refs):
    if window["committed"]:
        return []
    bronze.renew(conn, window)
    if len(refs) != len(ROUTES):
        raise ContractError("Extracción incompleta")
    observations = []
    for route, ref in zip(ROUTES, refs, strict=True):
        index = json.loads(load(s3, window, ref))
        if (
            index["route"] != route
            or not index["parts"]
            or index["pages"] != len(index["parts"])
            or len({p["uri"] for p in index["parts"]}) != index["pages"]
        ):
            raise ContractError("Índice de extracción incoherente")
        count = 0
        for i, part in enumerate(index["parts"]):
            raw = load(s3, window, part)
            data = json.loads(raw)
            if (
                len(raw) != part["bytes"]
                or data["seed_id"] != window["seed_id"]
                or len(data["items"]) != part["count"]
                or data["total"] != index["count"]
                or (data["next_cursor"] is None) != (i == index["pages"] - 1)
            ):
                raise ContractError("Página raw divergente")
            count += part["count"]
        if count != index["count"]:
            raise ContractError("Conteo raw divergente")
        observations.append({k: v for k, v in index.items() if k != "parts"})
    return observations


def preserve(conn, s3, window, refs, observations):
    if window["committed"]:
        return bronze.committed(conn, window)
    bronze.renew(conn, window)
    document = {
        "schema_version": 1,
        "dataset": bronze.DATASET,
        "window": window,
        "indexes": refs,
        "observations": observations,
    }
    raw = encode(document)
    return store(s3, window, f"manifest-{hashlib.sha256(raw).hexdigest()}.json", raw)


def publish(conn, s3, window, manifest):
    if window["committed"]:
        return bronze.committed(conn, window)
    document = json.loads(load(s3, window, manifest))
    if document["window"] != window or document["dataset"] != bronze.DATASET:
        raise ContractError("Manifest ajeno a la ventana")
    observations = verify(conn, s3, window, document["indexes"])
    if observations != document["observations"]:
        raise ContractError("Manifest inconsistente")
    return bronze.commit(conn, window, manifest, observations)


def check_asset(conn, s3, window, publication):
    current = bronze.committed(conn, window)
    if current != publication:
        raise ContractError("Publicación inconsistente")
    load(s3, window, current)
    return current
