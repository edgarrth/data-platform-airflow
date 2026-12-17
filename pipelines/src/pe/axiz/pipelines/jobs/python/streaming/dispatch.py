"""P31. El ledger decide qué avisos son verificables, aun si Kafka los reentrega."""

import hashlib
import json
from contextlib import closing
from uuid import UUID

from ..bronze_paths import check_stream_key
from .signals import MAX_BYTES, ROUTES, asset


def pending(db):
    return [
        dict(window_id=str(window), generation=str(generation), dataset=topic)
        for window, generation, topic in db.execute("""SELECT w.window_id,w.generation,w.dataset
            FROM control.stream_window w JOIN control.transport_outbox o USING(window_id)
            WHERE w.closed_at IS NOT NULL AND o.dispatched_at IS NULL AND o.quarantined_at IS NULL
            AND (o.claimed_at IS NULL OR o.claimed_at<clock_timestamp()-interval '5 minutes')
            ORDER BY w.closed_at,w.window_id LIMIT 128""").fetchall()
    ]


def records(db, s3, item):
    topic = item["dataset"]
    if topic not in ROUTES:
        raise ValueError("Tópico fuera del registro")
    key = UUID(item["window_id"])
    generation = UUID(item["generation"])
    window = db.execute(
        """SELECT record_count,offsets FROM control.stream_window
        WHERE window_id=%s AND generation=%s AND dataset=%s AND closed_at IS NOT NULL
        AND record_count BETWEEN 1 AND 50000""",
        (key, generation, topic),
    ).fetchone()
    if not window:
        raise ValueError("Ventana sin commit")
    rows = db.execute(
        """SELECT manifest,digest,ordinal,partition_id,kafka_offset
        FROM control.stream_delivery WHERE window_id=%s AND topic=%s AND generation=%s
        ORDER BY manifest,ordinal LIMIT 50001""",
        (key, topic, generation),
    ).fetchall()
    if len(rows) != window[0]:
        raise ValueError("Cobertura incompleta del ledger")
    current = None
    bounds = {}
    for path, digest, ordinal, partition, offset in rows:
        check_stream_key(path, generation, topic, digest)
        if current != path:
            with closing(s3.get_object(Bucket="bronze", Key=path)["Body"]) as stream:
                data = stream.read(MAX_BYTES + 1)
            if len(data) > MAX_BYTES:
                raise ValueError("Objeto demasiado grande")
            if hashlib.sha256(data).digest() != digest:
                raise ValueError("Objeto Bronze corrupto")
            lines = data.splitlines()
            current = path
        if not 0 <= ordinal < len(lines):
            raise ValueError("Ordinal inválido")
        record = json.loads(lines[ordinal])
        if (record["topic"], record["partition"], record["offset"]) != (topic, partition, offset):
            raise ValueError("Posición de Kafka incompatible con el ledger")
        limits = bounds.setdefault(str(partition), [offset, offset])
        limits[0] = min(limits[0], offset)
        limits[1] = max(limits[1], offset)
        yield record
    if bounds != window[1]:
        raise ValueError("Los extremos de las particiones no coinciden")


def verify(db, s3, window):
    from botocore.exceptions import ClientError

    try:
        if not sum(1 for _ in records(db, s3, window)):
            raise ValueError("Aviso sin entregas")
        return [window]
    except ClientError as error:
        if error.response["Error"]["Code"] not in ("NoSuchKey", "NotFound"):
            raise
        reason = "MISSING_BRONZE"
    except (ValueError, KeyError, TypeError, RecursionError):
        reason = "INTEGRITY_FAILURE"
    from psycopg.types.json import Jsonb

    with db.transaction():
        row = db.execute(
            """UPDATE control.transport_outbox SET quarantined_at=clock_timestamp(), failure_reason=%s
            WHERE window_id=%s AND dispatched_at IS NULL AND quarantined_at IS NULL
            AND (claimed_at IS NULL OR claimed_at<clock_timestamp()-interval '5 minutes') RETURNING window_id""",
            (reason, window["window_id"]),
        ).fetchone()
        if row:
            db.execute(
                """INSERT INTO control.component_observation(component,healthy,details)
                VALUES ('bronze_integrity',false,%s)""",
                (Jsonb(dict(code=reason, window_id=window["window_id"])),),
            )
    raise ValueError("Ventana bloqueada por integridad: " + window["window_id"])


def claim(db, windows, owner):
    result = []
    with db.transaction():
        for item in windows:
            row = db.execute(
                """UPDATE control.transport_outbox
              SET owner=%s,claimed_at=clock_timestamp(),claim_epoch=claim_epoch+1
              WHERE window_id=%s AND dispatched_at IS NULL AND quarantined_at IS NULL
                AND (owner IS NULL OR owner=%s OR claimed_at<clock_timestamp()-interval '5 minutes')
              RETURNING claim_epoch""",
                (owner, item["window_id"], owner),
            ).fetchone()
            if row:
                result.append({**item, "asset": asset(item["dataset"]), "claim_epoch": row[0]})
    return result


def claim_epoch(item):
    token = item.get("claim_epoch")
    if type(token) is not int or token < 1:
        raise ValueError("El intento no tiene una versión de reserva vigente")
    return token


def renew_claim(db, items, owner):
    with db.transaction():
        for item in items:
            row = db.execute(
                """UPDATE control.transport_outbox SET claimed_at=clock_timestamp()
                WHERE window_id=%s AND owner=%s AND claim_epoch=%s
                  AND dispatched_at IS NULL AND quarantined_at IS NULL
                  AND claimed_at>=clock_timestamp()-interval '5 minutes'
                RETURNING window_id""",
                (item["window_id"], owner, claim_epoch(item)),
            ).fetchone()
            if not row:
                raise ValueError("Reserva vencida o sustituida antes de emitir")


def acknowledge(db, items, owner):
    with db.transaction():
        for item in items:
            row = db.execute(
                """UPDATE control.transport_outbox SET dispatched_at=coalesce(dispatched_at,clock_timestamp())
                WHERE window_id=%s AND owner=%s AND claim_epoch=%s AND quarantined_at IS NULL
                  AND (dispatched_at IS NOT NULL OR claimed_at>=clock_timestamp()-interval '5 minutes')
                RETURNING window_id""",
                (item["window_id"], owner, claim_epoch(item)),
            ).fetchone()
            if not row:
                raise ValueError("Claim sustituido antes de confirmar la emisión")
    return len(items)
