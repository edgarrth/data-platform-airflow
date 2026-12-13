"""Control de la extracción conjunta P08. Sólo el registro SQL hace visible un lote."""

import hashlib
import json
from datetime import UTC, datetime
from uuid import uuid4

from pe.axiz.data_engineering.application.window_resolver import WindowResolver
from psycopg.types.json import Jsonb

PIPELINE = "customer_fx_api_ingestion"
SOURCE = "http_customer_fx"
DATASET = "customer_fx"


class StaleAttempt(RuntimeError):
    """Otro intento o checkpoint ya gobierna la ventana."""


def _lock(conn):
    conn.execute("SET LOCAL lock_timeout='5s'")
    conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s,0))", (PIPELINE,))


def _checkpoint(conn):
    row = conn.execute(
        """
        SELECT cursor_value, version FROM control.pipeline_checkpoint
        WHERE pipeline_id=%s AND source_id=%s AND partition_key='all' FOR UPDATE
    """,
        (PIPELINE, SOURCE),
    ).fetchone()
    return (datetime.fromisoformat(row[0]["until"]), row[1]) if row else (None, 0)


def resolve(conn, run_id: str, seed: str, *, overlap_minutes: int = 15) -> dict:
    """Congela el corte en el primer claim. Un retry no cambia la ventana."""
    from datetime import timedelta

    with conn.transaction():
        _lock(conn)
        checkpoint, version = _checkpoint(conn)
        row = conn.execute(
            """
            SELECT b.batch_id,b.attempt_id,b.fencing_token,w.lower_bound,w.upper_bound,
                   w.seed_id,b.state,w.checkpoint_version,b.lease_until > clock_timestamp()
            FROM control.extraction_window w JOIN control.data_batch b USING(batch_id)
            WHERE w.pipeline_id=%s AND w.source_id=%s AND w.run_id=%s FOR UPDATE OF b
        """,
            (PIPELINE, SOURCE, run_id),
        ).fetchone()
        if not row:
            if conn.execute(
                """
                SELECT EXISTS(SELECT FROM control.data_batch WHERE dataset=%s
                    AND state='CLAIMED' AND lease_until>clock_timestamp())
            """,
                (DATASET,),
            ).fetchone()[0]:
                raise StaleAttempt("Hay una extracción en curso")
            batch, attempt, token, state = uuid4(), uuid4(), 1, "CLAIMED"
            upper = conn.execute("SELECT clock_timestamp()").fetchone()[0]
            window = WindowResolver.extraction(
                batch_id=str(batch),
                checkpoint=checkpoint,
                upper=upper,
                source_id=seed,
                overlap=timedelta(minutes=overlap_minutes),
            )
            lower, upper = window.start, window.end
            identity = hashlib.sha256(
                json.dumps([seed, version, upper.isoformat()]).encode()
            ).hexdigest()
            conn.execute(
                """
                INSERT INTO control.data_batch(batch_id,dataset,contract_version,input_identity,
                    processing_version,state,attempt_id,fencing_token,lease_owner,lease_until)
                VALUES (%s,%s,'1',%s,'1','CLAIMED',%s,1,%s,clock_timestamp()+interval '10 minutes')
            """,
                (batch, DATASET, identity, attempt, run_id),
            )
            conn.execute(
                """
                INSERT INTO control.extraction_window(batch_id,pipeline_id,source_id,run_id,
                    seed_id,checkpoint_version,lower_bound,upper_bound)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
            """,
                (batch, PIPELINE, SOURCE, run_id, seed, version, lower, upper),
            )
        else:
            batch, attempt, token, lower, upper, frozen, state, previous, live = row
            if state != "COMMITTED":
                if frozen != seed or previous != version or state != "CLAIMED":
                    raise StaleAttempt("Ventana obsoleta o seed sustituido")
                if not live:
                    if conn.execute(
                        """
                        SELECT EXISTS(SELECT FROM control.data_batch WHERE dataset=%s
                                AND state='CLAIMED' AND lease_until>clock_timestamp())
                    """,
                        (DATASET,),
                    ).fetchone()[0]:
                        raise StaleAttempt("Otra extracción está activa")
                    token += 1
                    attempt = uuid4()
                    conn.execute(
                        """
                        UPDATE control.data_batch SET attempt_id=%s,fencing_token=%s,
                        lease_until=clock_timestamp()+interval '10 minutes' WHERE batch_id=%s
                    """,
                        (attempt, token, batch),
                    )
            seed = frozen
        return {
            "batch_id": str(batch),
            "attempt_id": str(attempt),
            "fence": token,
            "since": lower.astimezone(UTC).isoformat() if lower else None,
            "until": upper.astimezone(UTC).isoformat(),
            "seed_id": seed,
            "committed": state == "COMMITTED",
        }


def renew(conn, window):
    row = conn.execute(
        """
        UPDATE control.data_batch SET lease_until=clock_timestamp()+interval '10 minutes'
        WHERE batch_id=%s AND attempt_id=%s AND fencing_token=%s
            AND state='CLAIMED' AND lease_until>clock_timestamp() RETURNING batch_id
    """,
        (window["batch_id"], window["attempt_id"], window["fence"]),
    ).fetchone()
    if not row:
        raise StaleAttempt("Lease vencido o intento reemplazado")


def committed(conn, window):
    row = conn.execute(
        """
        SELECT p.publication_id,p.target_ref,p.manifest_sha256,b.output_count
        FROM control.data_batch b JOIN control.data_publication p USING(batch_id)
        WHERE b.batch_id=%s AND b.state='COMMITTED' AND p.target_type='BRONZE'
            AND p.status='COMMITTED' AND p.target_ref=b.manifest_uri
    """,
        (window["batch_id"],),
    ).fetchone()
    if not row:
        raise StaleAttempt("Lote sin confirmar")
    return {
        "batch_id": window["batch_id"],
        "publication_id": str(row[0]),
        "uri": row[1],
        "sha256": row[2].hex(),
        "count": row[3],
    }


def commit(conn, window, manifest, observations):
    """El cambio del cursor, la publicación y la notificación comparten el mismo commit."""
    with conn.transaction():
        _lock(conn)
        current = conn.execute(
            """
            SELECT b.state,w.checkpoint_version,w.upper_bound,w.seed_id,w.lower_bound
            FROM control.data_batch b JOIN control.extraction_window w USING(batch_id)
            WHERE batch_id=%s AND pipeline_id=%s AND source_id=%s FOR UPDATE OF b
        """,
            (window["batch_id"], PIPELINE, SOURCE),
        ).fetchone()
        if not current:
            raise StaleAttempt("Lote desconocido")
        if current[0] == "COMMITTED":
            return committed(conn, window)
        renew(conn, window)
        _, version = _checkpoint(conn)
        if (
            version != current[1]
            or current[2] != datetime.fromisoformat(window["until"])
            or window["seed_id"] != current[3]
            or current[4] != (datetime.fromisoformat(window["since"]) if window["since"] else None)
        ):
            raise StaleAttempt("Checkpoint o corte divergente")
        publication = uuid4()
        batch = window["batch_id"]
        if len(observations) != 2 or {o["route"] for o in observations} != {
            "customers",
            "fx-rates",
        }:
            raise ValueError("Falta una extracción")
        total = sum(o["count"] for o in observations)
        conn.execute(
            """
            UPDATE control.data_batch SET state='COMMITTED',manifest_uri=%s,lease_until=NULL,
                   input_count=%s,output_count=%s,rejected_count=0 WHERE batch_id=%s
        """,
            (manifest["uri"], total, total, batch),
        )
        conn.execute(
            """
            INSERT INTO control.data_publication(publication_id,dataset,batch_id,target_type,
                 target_ref,manifest_sha256,status) VALUES (%s,%s,%s,'BRONZE',%s,%s,'COMMITTED')
        """,
            (publication, DATASET, batch, manifest["uri"], bytes.fromhex(manifest["sha256"])),
        )
        for obs in observations:
            conn.execute(
                """
                INSERT INTO control.source_ingestion_observation(observation_id,batch_id,attempt_id,
                    route,generation,started_at,finished_at,record_count,page_count,retry_count)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            """,
                (
                    uuid4(),
                    batch,
                    window["attempt_id"],
                    obs["route"],
                    window["fence"],
                    obs["start"],
                    obs["end"],
                    obs["count"],
                    obs["pages"],
                    obs["retries"],
                ),
            )
        conn.execute(
            """
            INSERT INTO control.pipeline_checkpoint(pipeline_id,source_id,partition_key,cursor_value,
                version,last_batch_id) VALUES (%s,%s,'all',%s,%s,%s)
            ON CONFLICT (pipeline_id,source_id,partition_key) DO UPDATE SET
                cursor_value=excluded.cursor_value,version=excluded.version,
                last_batch_id=excluded.last_batch_id,updated_at=clock_timestamp()
        """,
            (
                PIPELINE,
                SOURCE,
                Jsonb({"until": window["until"], "seed_id": window["seed_id"]}),
                version + 1,
                batch,
            ),
        )
        conn.execute(
            """
            INSERT INTO control.metadata_outbox(event_id,entity_key,event_type,payload)
            VALUES (%s,%s,'BRONZE_COMMITTED',%s)
        """,
            (publication, DATASET, Jsonb({"batch_id": batch, **manifest})),
        )
        return committed(conn, window)
