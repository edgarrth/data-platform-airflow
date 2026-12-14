"""P06. Una ventana por corrida y cuatro posiciones de lectura en un solo commit."""

import hashlib
import json
from contextlib import closing
from datetime import UTC, datetime
from decimal import Decimal
from uuid import uuid4
from zoneinfo import ZoneInfo

import psycopg
from psycopg.types.json import Jsonb

from ..bronze_paths import BATCH_ROOTS
from .bronze import StaleAttempt, committed, renew
from .relational import MASTERS, Cursor, extract_full_consistent, incremental

PIPELINE = "master_data_ingestion"
SOURCE = "pg_source"
DATASET = "master_data"


def positions(conn):
    rows = conn.execute(
        """SELECT partition_key,cursor_value,version FROM control.pipeline_checkpoint
        WHERE pipeline_id=%s AND source_id=%s FOR UPDATE""",
        (PIPELINE, SOURCE),
    ).fetchall()
    if rows and ({k for k, _, _ in rows} != set(MASTERS) or len({v for _, _, v in rows}) != 1):
        raise StaleAttempt("Checkpoints de maestros incompletos")
    return {k: pos for k, pos, _ in rows}, rows[0][2] if rows else 0


def lock(conn):
    conn.execute("SET LOCAL lock_timeout='5s'")
    conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s,0))", (PIPELINE,))


def resolve(conn, config, run):
    with conn.transaction():
        lock(conn)
        cursors, version = positions(conn)
        row = conn.execute(
            """SELECT batch_id,attempt_id,fencing_token,state,upper_bound,checkpoint_version,
            lease_until>clock_timestamp() FROM control.data_batch JOIN control.extraction_window USING(batch_id)
            WHERE pipeline_id=%s AND source_id=%s AND run_id=%s FOR UPDATE OF data_batch""",
            (PIPELINE, SOURCE, run),
        ).fetchone()
        if row:
            batch, attempt, fence, state, upper, prior, live = row
            if state == "COMMITTED":
                return {"batch_id": str(batch), "committed": True}
            if prior != version or state != "CLAIMED":
                raise StaleAttempt("Corte obsoleto")
            if not live:
                if conn.execute(
                    """SELECT 1 FROM control.data_batch WHERE dataset=%s AND batch_id<>%s
                         AND state='CLAIMED' AND lease_until>clock_timestamp()""",
                    (DATASET, batch),
                ).fetchone():
                    raise StaleAttempt("Otra extracción de maestros está activa")
                fence += 1
                attempt = uuid4()
                conn.execute(
                    """UPDATE control.data_batch SET attempt_id=%s,fencing_token=%s,
                    lease_until=clock_timestamp()+interval '10 min' WHERE batch_id=%s""",
                    (attempt, fence, batch),
                )
        else:
            if conn.execute(
                """SELECT 1 FROM control.data_batch WHERE dataset=%s
                 AND state='CLAIMED' AND lease_until>clock_timestamp()""",
                (DATASET,),
            ).fetchone():
                raise StaleAttempt("Ya hay una extracción de maestros en curso")
            batch, attempt, fence = uuid4(), uuid4(), 1
            with psycopg.connect(**config, connect_timeout=8) as db:
                upper = db.execute("SELECT clock_timestamp()").fetchone()[0]
            if any(datetime.fromisoformat(pos["instant"]) > upper for pos in cursors.values()):
                raise StaleAttempt("Reloj de origen anterior al cursor")
            conn.execute(
                """INSERT INTO control.data_batch(batch_id,dataset,contract_version,input_identity,
                processing_version,state,attempt_id,fencing_token,lease_owner,lease_until)
                VALUES (%s,%s,'1',%s,'1','CLAIMED',%s,1,%s,clock_timestamp()+interval '10 min')""",
                (batch, DATASET, hashlib.sha256(run.encode()).hexdigest(), attempt, run),
            )
            conn.execute(
                """INSERT INTO control.extraction_window(batch_id,pipeline_id,source_id,run_id,
                seed_id,checkpoint_version,upper_bound) VALUES (%s,%s,%s,%s,%s,%s,%s)""",
                (batch, PIPELINE, SOURCE, run, SOURCE, version, upper),
            )
        return dict(
            batch_id=str(batch),
            attempt_id=str(attempt),
            fence=fence,
            committed=False,
            version=version,
            cursors=cursors,
            until=upper.astimezone(UTC).isoformat(),
        )


def prefix(window):
    day = datetime.fromisoformat(window["until"]).astimezone(ZoneInfo("America/Lima")).date()
    return f"{BATCH_ROOTS['master_data']}/business_date={day}/batch_id={window['batch_id']}/attempt_id={window['attempt_id']}/"


def encode(value):
    def native(item):
        if isinstance(item, datetime):
            return item.astimezone(UTC).isoformat()
        if isinstance(item, Decimal) and item.is_finite():
            return format(item, "f")
        raise TypeError("Tipo de maestro no admitido")

    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), default=native, allow_nan=False
    ).encode()


def get(s3, window, ref):
    if not ref["key"].startswith(prefix(window)) or not 0 < ref["bytes"] <= 8 * 2**20:
        raise ValueError("Objeto ajeno al lote o de tamaño inválido")
    with closing(s3.get_object(Bucket="bronze", Key=ref["key"])["Body"]) as body:
        data = body.read(ref["bytes"] + 1)
    if len(data) != ref["bytes"] or hashlib.sha256(data).hexdigest() != ref["sha256"]:
        raise ValueError("Objeto de maestros no íntegro")
    return json.loads(data)


def put(s3, window, suffix, raw):
    data = encode(raw)
    if len(data) > 8 * 2**20:
        raise ValueError("Reducir el tamaño de página de maestros")
    key = prefix(window) + suffix
    s3.put_object(
        Bucket="bronze", Key=key, Body=data, IfNoneMatch="*", ContentType="application/json"
    )
    return dict(key=key, sha256=hashlib.sha256(data).hexdigest(), bytes=len(data))


def extract(conn, s3, config, window, table=None, *, page_size=1000):
    renew(conn, window)
    pages = {k: [] for k in MASTERS}
    path = uuid4().hex
    started = datetime.now(UTC)

    def write(name, index, rows):
        pages[name].append(put(s3, window, f"{path}/{name}/{index:08}.json", rows))

    if table is None:
        cut, point, results = extract_full_consistent(config, write, page_size=page_size)
        cut = str(cut)
    else:
        cursor = window["cursors"][table]
        lower = Cursor(datetime.fromisoformat(cursor["instant"]), cursor["key"])
        cut = point = None
        with psycopg.connect(
            **config, connect_timeout=8, options="-c statement_timeout=90000"
        ) as source:
            _, result = incremental(
                source,
                table,
                write,
                lower=lower,
                upper=datetime.fromisoformat(window["until"]),
                page_size=page_size,
            )
        results = {table: result}
    refs = []
    for name, result in results.items():
        previous = window["cursors"].get(name)
        last = result.last
        cursor = (
            {"instant": last.instant.isoformat(), "key": last.key}
            if last
            and (
                not previous
                or last >= Cursor(datetime.fromisoformat(previous["instant"]), previous["key"])
            )
            else previous or {"instant": window["until"], "key": ""}
        )
        manifest = dict(
            table=name,
            batch_id=window["batch_id"],
            cut_id=cut,
            consistent_point=point,
            count=result.rows,
            pages=pages[name],
            cursor=cursor,
            started=started,
            finished=datetime.now(UTC),
            route="full" if cut else "incremental",
            upper=window["until"],
            previous=previous,
        )
        refs.append(put(s3, window, f"{path}/{name}/manifest.json", manifest))
    return refs


def verify(s3, window, refs):
    if len(refs) != len(MASTERS):
        raise ValueError("Conjunto incompleto")
    manifests = {}
    for ref in refs:
        m = get(s3, window, ref)
        name = m["table"]
        if (
            name not in MASTERS
            or name in manifests
            or m["batch_id"] != window["batch_id"]
            or m["upper"] != window["until"]
            or m["previous"] != window["cursors"].get(name)
        ):
            raise ValueError("Manifest de otra ventana")
        base = ref["key"].removesuffix("manifest.json")
        if not base.endswith(f"/{name}/") or any(
            page["key"] != f"{base}{index:08}.json" for index, page in enumerate(m["pages"])
        ):
            raise ValueError("Página duplicada o fuera de orden")
        if sum(len(get(s3, window, page)) for page in m["pages"]) != m["count"]:
            raise ValueError("Conteo inconsistente")
        manifests[name] = m
    cuts = {(m["cut_id"], m["consistent_point"]) for m in manifests.values()}
    if (
        len(cuts) != 1
        or (window["version"] == 0 and not all(next(iter(cuts))))
        or (window["version"] and cuts != {(None, None)})
    ):
        raise ValueError("Cortes incompatibles")
    return manifests


def publish(conn, s3, window, refs):
    if window["committed"]:
        return committed(conn, window)
    manifests = verify(s3, window, refs)
    bundle = put(
        s3,
        window,
        f"{uuid4().hex}/manifest.json",
        {"datasets": refs, "batch_id": window["batch_id"]},
    )
    get(s3, window, bundle)
    batch = window["batch_id"]
    with conn.transaction():
        lock(conn)
        row = conn.execute(
            """SELECT b.state,w.upper_bound,w.checkpoint_version FROM control.data_batch b
            JOIN control.extraction_window w USING(batch_id)
            WHERE batch_id=%s AND w.pipeline_id=%s FOR UPDATE OF b""",
            (batch, PIPELINE),
        ).fetchone()
        if not row:
            raise StaleAttempt("Lote no registrado")
        if row[0] == "COMMITTED":
            return committed(conn, window)
        renew(conn, window)
        if (
            row[1] != datetime.fromisoformat(window["until"])
            or row[2] != window["version"]
            or positions(conn) != (window["cursors"], window["version"])
        ):
            raise StaleAttempt("Corte vencido")
        count = sum(m["count"] for m in manifests.values())
        uri = "s3://bronze/" + bundle["key"]
        publication = uuid4()
        conn.execute(
            """UPDATE control.data_batch SET state='COMMITTED',manifest_uri=%s,lease_until=NULL,
            input_count=%s,output_count=%s,rejected_count=0 WHERE batch_id=%s""",
            (uri, count, count, batch),
        )
        conn.execute(
            """INSERT INTO control.data_publication(publication_id,dataset,batch_id,target_type,
            target_ref,manifest_sha256,status) VALUES (%s,%s,%s,'BRONZE',%s,%s,'COMMITTED')""",
            (publication, DATASET, batch, uri, bytes.fromhex(bundle["sha256"])),
        )
        for name, m in manifests.items():
            conn.execute(
                """INSERT INTO control.pipeline_checkpoint(pipeline_id,source_id,partition_key,
                cursor_value,version,last_batch_id) VALUES (%s,%s,%s,%s,%s,%s)
                ON CONFLICT (pipeline_id,source_id,partition_key) DO UPDATE SET cursor_value=excluded.cursor_value,
                version=excluded.version,last_batch_id=excluded.last_batch_id,updated_at=clock_timestamp()""",
                (PIPELINE, SOURCE, name, Jsonb(m["cursor"]), window["version"] + 1, batch),
            )
            conn.execute(
                """INSERT INTO control.source_ingestion_observation(observation_id,batch_id,attempt_id,
                route,generation,started_at,finished_at,record_count,page_count,retry_count)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,0)""",
                (
                    uuid4(),
                    batch,
                    window["attempt_id"],
                    name,
                    window["fence"],
                    m["started"],
                    m["finished"],
                    m["count"],
                    len(m["pages"]),
                ),
            )
        conn.execute(
            """INSERT INTO control.metadata_outbox(event_id,entity_key,event_type,payload)
            VALUES (%s,%s,'BRONZE_COMMITTED',%s)""",
            (
                publication,
                DATASET,
                Jsonb({"batch_id": batch, "uri": uri, "sha256": bundle["sha256"]}),
            ),
        )
        return committed(conn, window)


def frozen_versions(conn, s3, table):
    """Cotejo del snapshot inicial sin consultar el origen vivo."""
    from .relational import KEYS

    if table not in ("customers", "merchants"):
        raise ValueError("Maestro CDC no registrado")
    row = conn.execute(
        """SELECT b.batch_id,b.attempt_id,w.upper_bound,p.target_ref,p.manifest_sha256
        FROM control.data_publication p JOIN control.data_batch b USING(batch_id)
        JOIN control.extraction_window w USING(batch_id)
        WHERE w.pipeline_id=%s AND w.checkpoint_version=0 AND b.state='COMMITTED'
          AND p.target_type='BRONZE' AND p.status='COMMITTED' AND p.target_ref=b.manifest_uri
          AND b.dataset=%s AND p.dataset=b.dataset""",
        (PIPELINE, DATASET),
    ).fetchone()
    if not row:
        return None
    batch, attempt, upper, uri, sha = row
    window = dict(
        batch_id=str(batch),
        attempt_id=str(attempt),
        until=upper.astimezone(UTC).isoformat(),
        cursors={},
        version=0,
    )
    key = uri.removeprefix("s3://bronze/")
    if not uri.startswith("s3://bronze/" + prefix(window)):
        raise ValueError("Referencia de maestros fuera del lote")
    size = s3.head_object(Bucket="bronze", Key=key)["ContentLength"]
    bundle = get(s3, window, dict(key=key, bytes=size, sha256=sha.hex()))
    if bundle["batch_id"] != str(batch):
        raise ValueError("Manifest de otro lote")
    manifest = verify(s3, window, bundle["datasets"])[table]
    versions = {
        (item[KEYS[table]], item["source_version"])
        for page in manifest["pages"]
        for item in get(s3, window, page)
    }
    if len(versions) != manifest["count"]:
        raise ValueError("Claves repetidas en el snapshot de maestros")
    return versions
