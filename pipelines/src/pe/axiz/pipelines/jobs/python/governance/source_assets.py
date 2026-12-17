"""Linaje de autorizaciones a partir de la tabla fuente y las dos capturas verificadas."""

from contextlib import ExitStack

from . import bronze_assets, stream_assets

SERVICE = "edep_source_pg"
DATABASE = SERVICE + ".source"
SCHEMA = DATABASE + ".payments"
AUTHORIZATIONS = SCHEMA + ".authorizations"
TOPIC = "cdc.pg.source.payments.authorizations"
EDGES = 3


def columns(table="authorizations"):
    from ..ingestion import poll_runtime, polling

    kinds = {
        "text": "STRING",
        "bigint": "BIGINT",
        "numeric": "DECIMAL",
        "timestamp with time zone": "TIMESTAMPZ",
    }
    with ExitStack() as stack:
        db = poll_runtime.connect(stack, polling.AUTH)
        rows = db.execute(
            """SELECT column_name,data_type,numeric_precision,numeric_scale
               FROM information_schema.columns
               WHERE table_schema='payments' AND table_name=%s
               ORDER BY ordinal_position""",
            (table,),
        ).fetchall()
    if not rows:
        raise ValueError("No se pudo leer el esquema de PostgreSQL para " + table)
    result = []
    for name, kind, precision, scale in rows:
        field = dict(name=name, dataType=kinds[kind], dataTypeDisplay=kind)
        if kind == "numeric":
            field.update(precision=precision, scale=scale)
        result.append(field)
    return result


def authorization_table(client, *, write):
    return table(
        client,
        SCHEMA,
        "authorizations",
        columns(),
        "payments_data",
        "Tabla PostgreSQL de autorizaciones capturadas por P04, P05 y Debezium.",
        write=write,
    )


def table(client, schema, name, fields, team, description, *, write):
    fqn = f"{schema}.{name}"
    owner = {"type": "team", "id": client.entity("teams", team)["id"]}
    current = client.entity("tables", fqn, fields="columns,owners,tags", missing=True)
    if current is None and write:
        client.put(
            "tables",
            name=name,
            tableType="Regular",
            databaseSchema=schema,
            columns=fields,
            owners=[owner],
            tags=[bronze_assets.tag("Sensitivity.Restricted")],
            description=description,
        )
        current = client.entity("tables", fqn, fields="columns,owners,tags")
    observed = (current or {}).get("columns") or []
    schema_matches = len(observed) == len(fields) and all(
        all(actual.get(key) == value for key, value in expected.items())
        for actual, expected in zip(observed, fields, strict=True)
    )
    if (
        not current
        or current.get("fullyQualifiedName") != fqn
        or current.get("tableType") != "Regular"
        or current.get("deleted")
        or not schema_matches
        or owner["id"] not in {ref["id"] for ref in current.get("owners") or ()}
        or "Sensitivity.Restricted" not in {tag["tagFQN"] for tag in current.get("tags") or ()}
    ):
        raise ValueError("Ficha de origen divergente " + fqn)
    return current


def authorization_captures(db, batches=None):
    return db.execute(
        """SELECT b.batch_id::text,p.target_ref,encode(p.manifest_sha256,'hex')
           FROM control.poll_history h JOIN control.data_batch b USING(batch_id)
           JOIN control.data_publication p ON p.batch_id=b.batch_id AND p.dataset=b.dataset
           WHERE b.dataset='authorizations' AND b.state='COMMITTED'
             AND p.target_type='BRONZE' AND p.status='COMMITTED' AND p.target_ref=b.manifest_uri
             AND octet_length(p.manifest_sha256)=32
             AND starts_with(p.target_ref,'s3://bronze/payments/authorizations/')
             AND (%s::uuid[] IS NULL OR b.batch_id=ANY(%s::uuid[]))
           LIMIT %s""",
        (batches, batches, len(batches) if batches is not None else 1),
    ).fetchall()


def inventory(db, client, batch_assets):
    if "authorizations" not in batch_assets or not authorization_captures(db):
        return 0
    authorization_table(client, write=True)
    return 1


def link(db, client, batch_assets, streams, tables, *, write):
    if "authorizations" not in batch_assets:
        return 0
    if not authorization_captures(db):
        raise ValueError("Falta la captura PostgreSQL comprometida de autorizaciones")
    origin = authorization_table(client, write=False)
    batch = batch_assets["authorizations"]
    bronze_assets.verify_edges(
        client, [origin], batch, write=write, source_type="table", target_type="container"
    )
    cdc = streams.get(TOPIC)
    silver = tables.get("silver.authorizations")
    if not cdc or not silver:
        if not write:
            raise ValueError("Falta el tramo CDC de autorizaciones entre PostgreSQL y Silver")
        return 1
    topic, _ = cdc
    bronze_assets.verify_edges(
        client, [origin], topic, write=write, source_type="table", target_type="topic"
    )
    return 2


def verified_inputs(db, batches, windows):
    expected_batches = {(b["batch"], b["uri"], b["sha256"]) for b in batches}
    prior = authorization_captures(db, [b["batch"] for b in batches]) if batches else []
    if not expected_batches or not windows or set(prior) != expected_batches:
        raise ValueError("El corte Silver carece de capturas PostgreSQL de autorizaciones")
    verified = db.execute(
        """SELECT w.window_id::text,w.generation::text
           FROM control.stream_window w JOIN control.cdc_validation c USING(window_id)
           JOIN control.transport_outbox o USING(window_id)
           WHERE w.dataset=%s AND w.closed_at IS NOT NULL
             AND c.accepted+c.duplicates=w.record_count
             AND (c.comparison='MATCH' OR c.snapshot_records=0)
             AND c.emitted_at IS NOT NULL
             AND o.dispatched_at IS NOT NULL AND o.quarantined_at IS NULL
             AND w.window_id=ANY(%s::uuid[])""",
        (TOPIC, [row["window_id"] for row in windows]),
    ).fetchall()
    if set(verified) != {(w["window_id"], w["generation"]) for w in windows} or any(
        w["dataset"] != TOPIC for w in windows
    ):
        raise ValueError("El corte Silver contiene ventanas CDC de autorizaciones sin reconciliar")
    return {"table": AUTHORIZATIONS, "topic": bronze_assets.qualified(stream_assets.SERVICE, TOPIC)}
