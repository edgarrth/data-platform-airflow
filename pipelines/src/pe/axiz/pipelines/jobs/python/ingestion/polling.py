"""Cortes P04/P05/P07. Las páginas no viajan por XCom y sólo el commit avanza el cursor."""

import hashlib
import json
from contextlib import closing
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import uuid4

from psycopg.types.json import Jsonb

from ..bronze_paths import check_manifest, poll_prefix
from . import bronze, relational

AUTH = "authorizations"
DOCS = "disputes"
PIPELINES = {AUTH: "authorizations_incremental_load", DOCS: "disputes_ingestion"}
SOURCES = {AUTH: "pg_source", DOCS: "mongo_source"}
TABLES = {AUTH: (AUTH,), DOCS: (DOCS, "investigations")}


def encode(data):
    def native(value):
        if isinstance(value, datetime):
            return value.astimezone(UTC).isoformat()
        if isinstance(value, Decimal):
            return str(value)
        raise TypeError("Tipo de origen no serializable")

    return json.dumps(
        data, default=native, allow_nan=False, sort_keys=True, separators=(",", ":")
    ).encode()


def checkpoint(db, dataset):
    rows = db.execute(
        """SELECT partition_key,cursor_value,version FROM control.pipeline_checkpoint
        WHERE pipeline_id=%s AND source_id=%s FOR UPDATE""",
        (PIPELINES[dataset], SOURCES[dataset]),
    ).fetchall()
    if rows and (
        {key for key, _, _ in rows} != set(TABLES[dataset]) or len({v for _, _, v in rows}) != 1
    ):
        raise bronze.StaleAttempt("Vector de cursores incompleto")
    return {key: cursor for key, cursor, _ in rows}, rows[0][2] if rows else 0


def lock(db, dataset):
    db.execute("SET LOCAL lock_timeout='8s'")
    db.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s,0))", ("poll." + dataset,))


def claim(db, dataset, mode, run, upper, start, end):
    if mode not in ("full", "incremental", "snapshot") or upper.utcoffset() is None:
        raise ValueError("Corte de origen no permitido")
    source = SOURCES[dataset]
    pipeline = (
        "authorizations_full_load" if dataset == AUTH and mode == "full" else PIPELINES[dataset]
    )
    with db.transaction():
        lock(db, dataset)
        cursors, version = checkpoint(db, dataset)
        row = db.execute(
            """SELECT batch_id,attempt_id,fencing_token,state,upper_bound,checkpoint_version,
              lease_until>clock_timestamp(),seed_id FROM control.data_batch b JOIN control.extraction_window USING(batch_id)
              WHERE pipeline_id=%s AND source_id=%s AND run_id=%s FOR UPDATE OF b""",
            (pipeline, source, run),
        ).fetchone()
        if row and row[3] == "COMMITTED":
            return dict(batch_id=str(row[0]), committed=True, dataset=dataset)
        if db.execute(
            """SELECT 1 FROM control.data_batch WHERE dataset=%s AND state='CLAIMED'
                AND lease_until>clock_timestamp() AND batch_id IS DISTINCT FROM %s""",
            (dataset, row[0] if row else None),
        ).fetchone():
            raise bronze.StaleAttempt("Otra extracción del mismo origen está activa")
        if dataset == AUTH and ((mode == "full" and version) or (mode != "full" and not version)):
            raise bronze.StaleAttempt("P04 debe confirmar exactamente una vez antes de P05")
        if not version and mode == "incremental":
            mode = "full"
        if row:
            batch, attempt, fence, state, upper, prior, live, stored = row
            if state != "CLAIMED" or prior != version or stored != mode:
                raise bronze.StaleAttempt("Corte anterior incompatible")
            if not live:
                attempt = uuid4()
                fence += 1
                db.execute(
                    """UPDATE control.data_batch SET attempt_id=%s,fencing_token=%s,
                    lease_until=clock_timestamp()+interval '10 minutes' WHERE batch_id=%s""",
                    (attempt, fence, batch),
                )
        else:
            batch, attempt, fence = uuid4(), uuid4(), 1
            db.execute(
                """INSERT INTO control.data_batch(batch_id,dataset,contract_version,input_identity,
                processing_version,state,attempt_id,fencing_token,lease_owner,lease_until)
                VALUES (%s,%s,'1',%s,'1','CLAIMED',%s,1,%s,clock_timestamp()+interval '10 minutes')""",
                (batch, dataset, hashlib.sha256(encode([pipeline, run])).hexdigest(), attempt, run),
            )
            db.execute(
                """INSERT INTO control.extraction_window(batch_id,pipeline_id,source_id,run_id,
                seed_id,checkpoint_version,upper_bound) VALUES (%s,%s,%s,%s,%s,%s,%s)""",
                (batch, pipeline, source, run, mode, version, upper),
            )
        if any(datetime.fromisoformat(pos["instant"]) > upper for pos in cursors.values()):
            raise bronze.StaleAttempt("El reloj de origen retrocedió")
        return dict(
            batch_id=str(batch),
            attempt_id=str(attempt),
            dataset=dataset,
            mode=mode,
            fence=fence,
            committed=False,
            version=version,
            previous=cursors,
            upper=upper.isoformat(),
            start=start,
            end=end,
        )


def prefix(window):
    return poll_prefix(window)


def put(s3, key, raw):
    if not 0 < len(raw) <= 16 * 2**20:
        raise ValueError("Tamaño de página inválido")
    s3.put_object(Bucket="bronze", Key=key, Body=raw, IfNoneMatch="*")
    return {"key": key, "sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)}


def read(s3, ref):
    with closing(s3.get_object(Bucket="bronze", Key=ref["key"])["Body"]) as stream:
        raw = stream.read(16 * 2**20 + 1)
    if (
        len(raw) > 16 * 2**20
        or len(raw) != ref.get("bytes", len(raw))
        or hashlib.sha256(raw).hexdigest() != ref["sha256"]
    ):
        raise ValueError("Objeto divergente")
    return raw


def extract(db, s3, window, client):
    if window["committed"]:
        return {}
    bronze.renew(db, window)
    dataset = window["dataset"]
    folder = prefix(window) + uuid4().hex + "/"
    upper = datetime.fromisoformat(window["upper"])
    outputs = {}
    for table in TABLES[dataset]:
        previous = window["previous"].get(table)
        incremental = window["mode"] == "incremental"
        pages = []

        def write(index, raw, name=table, refs=pages):
            refs.append(put(s3, f"{folder}{name}/{index:08}.raw", raw))

        started = datetime.now(UTC)
        if dataset == AUTH:
            lower = (
                relational.Cursor(datetime.fromisoformat(previous["instant"]), previous["key"])
                if incremental
                else None
            )
            _, result = relational.incremental(
                client,
                table,
                lambda _, index, rows, push=write: push(index, encode(rows)),
                lower=lower,
                upper=upper,
            )
            count = result.rows
        else:
            from .documents import Position, snapshot

            lower = (
                Position(datetime.fromisoformat(previous["instant"]), previous["key"])
                if incremental and previous.get("key")
                else None
            )
            result = snapshot(
                client,
                table,
                write,
                mode=window["mode"] if lower or not incremental else "snapshot",
                checkpoint=lower,
                upper=upper,
                overlap=timedelta(minutes=15),
            )
            count = result.count
        last = result.last
        cursor = (
            {"instant": last.instant.isoformat(), "key": last.key}
            if last
            else previous or {"instant": window["upper"], "key": ""}
        )
        if previous and (cursor["instant"], cursor["key"]) < (previous["instant"], previous["key"]):
            cursor = previous
        outputs[table] = dict(
            pages=pages, count=count, cursor=cursor, started=started, finished=datetime.now(UTC)
        )
    return put(s3, folder + "manifest.json", encode({"window": window, "tables": outputs}))


def verify(s3, window, ref):
    check_manifest(window, ref["key"])
    manifest = json.loads(read(s3, ref))
    if manifest["window"] != window or set(manifest["tables"]) != set(TABLES[window["dataset"]]):
        raise ValueError("Manifest de otra ventana")
    for table, part in manifest["tables"].items():
        versions = []
        for index, page in enumerate(part["pages"]):
            if page["key"] != ref["key"].removesuffix("manifest.json") + f"{table}/{index:08}.raw":
                raise ValueError("Procedencia de página no válida")
            raw = read(s3, page)
            if table == AUTH:
                records = json.loads(raw)
                key = "authorization_id"
            else:
                from bson import decode_all

                records = decode_all(raw)
                key = "_id"
            versions.extend((str(r[key]), int(r["source_version"])) for r in records)
        if len(versions) != part["count"] or len(set(versions)) != len(versions):
            raise ValueError("Paginación incompleta o duplicada")
        part["versions"] = versions
    return manifest["tables"]


def publish(db, s3, window, ref):
    dataset = window["dataset"]
    batch = window["batch_id"]
    if window["committed"]:
        return bronze.committed(db, window)
    values = verify(s3, window, ref)
    with db.transaction():
        lock(db, dataset)
        if db.execute(
            "SELECT state FROM control.data_batch WHERE batch_id=%s FOR UPDATE", (batch,)
        ).fetchone() == ("COMMITTED",):
            return bronze.committed(db, window)
        bronze.renew(db, window)
        if checkpoint(db, dataset) != (window["previous"], window["version"]):
            raise bronze.StaleAttempt("Cambio de cursor concurrente")
        count = added = 0
        for table, part in values.items():
            count += part["count"]
            keys = [x[0] for x in part["versions"]]
            versions = [x[1] for x in part["versions"]]
            added += db.execute(
                """INSERT INTO control.poll_version(source,entity,entity_key,version,batch_id)
                SELECT %s,%s,k,v,%s FROM unnest(%s::text[],%s::bigint[]) AS t(k,v) ON CONFLICT DO NOTHING""",
                (SOURCES[dataset], table, batch, keys, versions),
            ).rowcount
            db.execute(
                """INSERT INTO control.pipeline_checkpoint(pipeline_id,source_id,partition_key,cursor_value,version,last_batch_id)
               VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT (pipeline_id,source_id,partition_key)
               DO UPDATE SET cursor_value=excluded.cursor_value,version=excluded.version,last_batch_id=excluded.last_batch_id,updated_at=clock_timestamp()""",
                (
                    PIPELINES[dataset],
                    SOURCES[dataset],
                    table,
                    Jsonb(part["cursor"]),
                    window["version"] + 1,
                    batch,
                ),
            )
            db.execute(
                """INSERT INTO control.source_ingestion_observation(observation_id,batch_id,attempt_id,route,generation,started_at,finished_at,record_count,page_count,retry_count)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,0)""",
                (
                    uuid4(),
                    batch,
                    window["attempt_id"],
                    table,
                    window["fence"],
                    part["started"],
                    part["finished"],
                    part["count"],
                    len(part["pages"]),
                ),
            )
        uri = "s3://bronze/" + ref["key"]
        publication = uuid4()
        db.execute(
            """UPDATE control.data_batch SET state='COMMITTED',manifest_uri=%s,lease_until=NULL,
            input_count=%s,output_count=%s,rejected_count=0 WHERE batch_id=%s""",
            (uri, count, added, batch),
        )
        db.execute(
            """INSERT INTO control.data_publication(publication_id,dataset,batch_id,target_type,target_ref,manifest_sha256,status)
            VALUES (%s,%s,%s,'BRONZE',%s,%s,'COMMITTED')""",
            (publication, dataset, batch, uri, bytes.fromhex(ref["sha256"])),
        )
        db.execute(
            """INSERT INTO control.poll_history(batch_id,interval_start,interval_end,mode,outcome) VALUES (%s,%s,%s,%s,%s)""",
            (
                batch,
                window["start"],
                window["end"],
                window["mode"],
                "SUCCESS" if added else "NO_NEW_DATA",
            ),
        )
        if added:
            db.execute(
                """INSERT INTO control.metadata_outbox(event_id,entity_key,event_type,payload) VALUES (%s,%s,'BRONZE_COMMITTED',%s)""",
                (publication, dataset, Jsonb(dict(batch_id=batch, uri=uri, sha256=ref["sha256"]))),
            )
        return bronze.committed(db, window)
