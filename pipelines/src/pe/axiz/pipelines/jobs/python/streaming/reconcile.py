"""Validación CDC por ventana cerrada a partir de los bytes originales."""

import base64
import hashlib
import json

from .dispatch import records
from .signals import ROUTES

CDC = {topic: name for topic, name in ROUTES.items() if topic.startswith("cdc.")}


def digest(*fields):
    return hashlib.sha256(
        json.dumps(fields, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    ).digest()


def envelope(record):
    topic = record["topic"]
    name = CDC[topic]
    key = json.loads(base64.b64decode(record["key"], validate=True))["payload"]
    if not key:
        raise ValueError("Falta clave CDC")
    business = digest(topic, key)
    if record["value"] is None:
        return (
            "tombstone",
            digest(topic, key, record["partition"], record["offset"]),
            business,
            None,
        )
    body = json.loads(base64.b64decode(record["value"], validate=True))
    if not body.get("schema"):
        raise ValueError("Debezium sin esquema")
    payload = body["payload"]
    source = payload["source"]
    op = payload["op"]
    if op not in ("r", "c", "u", "d"):
        raise ValueError("Operación de cambio no reconocida")
    before, after = payload.get("before"), payload.get("after")
    if (op in ("d", "u") and before is None) or (op == "d") != (after is None):
        raise ValueError("Falta imagen histórica o estado final incoherente")
    if topic.startswith("cdc.mongo."):
        if source["db"] != "source_disputes" or source["collection"] != name:
            raise ValueError("Namespace MongoDB no permitido")
        position = (source["ts_ms"], source["ord"], source.get("lsid"), source.get("txnNumber"))
        change = json.loads(after or before)
        if "_id" not in change:
            raise ValueError("Documento sin _id")
        entity = str(change["_id"])
    else:
        if (source["db"], source["schema"], source["table"]) != ("source", "payments", name):
            raise ValueError("Tabla de origen incompatible")
        position = (source["lsn"], source["txId"], source.get("sequence"))
        change = after or before
        primary = {
            "customers": "customer_id",
            "merchants": "merchant_id",
            "authorizations": "authorization_id",
        }[name]
        entity = change[primary]
        if key[primary] != entity:
            raise ValueError("La clave no corresponde a la imagen")
    if position[0] is None:
        raise ValueError("Falta posición de origen")
    version = change.get("source_version")
    if isinstance(version, dict):
        version = version.get("$numberInt", version.get("$numberLong"))
    if not version or int(version) < 1:
        raise ValueError("Se requiere versión de origen")
    return op, digest(topic, key, position, op, version), business, (entity, int(version))


def windows(db):
    rows = db.execute("""SELECT w.window_id,w.generation,w.dataset FROM control.stream_window w
        JOIN control.transport_outbox o USING(window_id)
        LEFT JOIN control.cdc_validation c USING(window_id)
        WHERE w.dataset LIKE 'cdc.%%' AND w.closed_at IS NOT NULL AND o.claimed_at IS NOT NULL
          AND o.quarantined_at IS NULL
          AND (c.window_id IS NULL OR c.emitted_at IS NULL OR (c.comparison='PENDING_CUT' AND w.dataset IN
          ('cdc.pg.source.payments.customers','cdc.pg.source.payments.merchants')))
          ORDER BY c.window_id IS NOT NULL,w.closed_at LIMIT 32""").fetchall()
    return [
        dict(window_id=str(key), generation=str(generation), dataset=topic)
        for key, generation, topic in rows
    ]


def reconcile(db, s3, item, owner):
    topic = item["dataset"]
    entity = CDC[topic]
    changes = []
    snapshots = set()
    for record in records(db, s3, item):
        op, identity, business, version = envelope(record)
        changes.append(
            (
                topic,
                identity,
                item["generation"],
                record["partition"],
                record["offset"],
                op,
                business,
            )
        )
        if op == "r":
            snapshots.add(version)
    comparison = "PENDING_CUT"
    if snapshots and len(snapshots) == len(changes):
        if entity in ("customers", "merchants"):
            from ..ingestion.masters import frozen_versions

            confirmed = frozen_versions(db, s3, entity)
        else:
            confirmed = set(
                db.execute(
                    """SELECT entity_key,version FROM control.poll_version
                WHERE entity=%s AND entity_key=ANY(%s)""",
                    (entity, [key for key, _ in snapshots]),
                ).fetchall()
            )
        if confirmed is not None and snapshots <= confirmed:
            comparison = "MATCH"
    with db.transaction():
        db.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s,0))", ("cdc." + topic,))
        existing = db.execute(
            "SELECT comparison,emitted_at FROM control.cdc_validation WHERE window_id=%s",
            (item["window_id"],),
        ).fetchone()
        if existing:
            if existing[0] == "PENDING_CUT" and comparison == "MATCH":
                db.execute(
                    "UPDATE control.cdc_validation SET comparison='MATCH' WHERE window_id=%s",
                    (item["window_id"],),
                )
            return {**item, "existing": existing[1] is not None, "comparison": comparison}
        if db.execute(
            """SELECT 1 FROM control.stream_delivery prior JOIN control.stream_delivery current
            ON prior.generation=current.generation AND prior.topic=current.topic AND prior.partition_id=current.partition_id
            AND prior.kafka_offset=current.kafka_offset-1
            LEFT JOIN control.cdc_validation c ON prior.window_id=c.window_id
            WHERE current.window_id=%s AND current.window_id<>prior.window_id AND c.window_id IS NULL LIMIT 1""",
            (item["window_id"],),
        ).fetchone():
            raise ValueError("Hay una ventana CDC anterior sin validar")
        # Una partición CDC dedicada no puede perder entregas en medio de su rango.
        if db.execute(
            """SELECT partition_id FROM control.stream_delivery WHERE window_id=%s
            GROUP BY partition_id HAVING max(kafka_offset)-min(kafka_offset)+1<>count(*)""",
            (item["window_id"],),
        ).fetchone():
            raise ValueError("Hueco de transporte dentro de la ventana")
        with db.cursor() as cur:
            cur.executemany(
                """INSERT INTO control.cdc_change(topic,identity_sha256,generation,partition_id,kafka_offset,operation,business_key_sha256)
                VALUES (%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
                changes,
            )
            count = cur.rowcount
        db.execute(
            """INSERT INTO control.cdc_validation(window_id,run_id,accepted,duplicates,comparison)
            VALUES (%s,%s,%s,%s,%s)""",
            (item["window_id"], owner, count, len(changes) - count, comparison),
        )
        return {**item, "existing": False, "accepted": count, "comparison": comparison}
