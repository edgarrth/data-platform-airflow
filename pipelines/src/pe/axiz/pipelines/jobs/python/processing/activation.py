"""Validación y compare-and-set de Gold. El receptor se fija dentro de la transacción."""

from ..governance.gate import resolve, revalidate, verified
from .plans import digest


def validate(db, target, key):
    context = resolve(db)
    if not verified(db, context) or context["release"] != key:
        raise ValueError("Falta la autorización de catálogo del candidato")
    snapshots, counts = db.execute(
        "SELECT snapshots,counts FROM control.gold_candidate WHERE release_id=%s", (key,)
    ).fetchone()
    staged = target.execute(
        """SELECT r.snapshots,r.counts,r.checksum FROM ops.gold_release r
          WHERE r.release_id=%s""",
        (key,),
    ).fetchone()
    if not staged or staged != (snapshots, counts, digest(snapshots)):
        raise ValueError("Versión o hash de proyección incompatible")
    observed = dict(
        target.execute(
            "SELECT dataset,count(*) FROM gold_store.projection WHERE release_id=%s GROUP BY dataset",
            (key,),
        ).fetchall()
    )
    n, start, end, bad = target.execute(
        """SELECT count(*),min(business_date),max(business_date)+1,
      count(*) FILTER(WHERE gross_amount-fee+included_adjustment_total<>net_amount OR net_amount<>net_expected OR net_amount+post_adjustment_total<>net_current)
      FROM gold_store.fct_settlements WHERE gold_release_id=%s""",
        (key,),
    ).fetchone()
    observed["fct_settlements"] = n
    if bad or not n or observed != counts:
        raise ValueError("Diferencia entre el candidato y su proyección")
    return start, end


def activate(db, target, key):
    from ..operations.historical import verify_activation

    revalidate(db, key)
    with target.transaction():
        target.execute("SELECT pg_advisory_xact_lock(hashtextextended('edep.gold.release',0))")
        start, end = validate(db, target, key)
        verify_activation(db, target, key)
        row = target.execute(
            "SELECT status FROM ops.gold_release WHERE release_id=%s FOR UPDATE", (key,)
        ).fetchone()
        if row[0] == "CERTIFIED":
            if not target.execute(
                "SELECT 1 FROM ops.active_release WHERE dataset='payments' AND release_id=%s",
                (key,),
            ).fetchone():
                raise ValueError("Reactivación no autorizada")
            return key
        target.execute(
            """INSERT INTO ops.publication_ledger(publication_id,release_id,checksum)
           SELECT publication_id,release_id::text,checksum FROM ops.gold_release WHERE release_id=%s
           ON CONFLICT(publication_id) DO NOTHING""",
            (key,),
        )
        if not target.execute(
            """SELECT 1 FROM ops.publication_ledger p JOIN ops.gold_release r USING(publication_id)
           WHERE r.release_id=%s AND p.release_id=r.release_id::text AND p.checksum=r.checksum""",
            (key,),
        ).fetchone():
            raise ValueError("El ledger no corresponde al staging")
        target.execute(
            """UPDATE ops.gold_release SET status='CERTIFIED',activated_at=clock_timestamp()
              WHERE release_id=%s AND status='STAGED'""",
            (key,),
        )
        target.execute(
            """INSERT INTO ops.active_release VALUES ('payments',%s,%s)
           ON CONFLICT(dataset) DO UPDATE SET release_id=excluded.release_id,publication_id=excluded.publication_id""",
            (key, key),
        )
        queue_deliveries(target, key, start, end)
        return key


def queue_deliveries(target, key, start, end):
    """Encola una revisión por receptor habilitado dentro de la activación de Gold."""
    queued = target.execute(
        """
        INSERT INTO ops.delivery_obligation
            (publication_id,target_id,dataset,scenario,window_start,window_end,revision,
             contract_version,release_id)
        SELECT %s,t.target_id,t.dataset,t.scenario,%s,%s,
            (SELECT coalesce(max(o.revision),0)+1 FROM ops.delivery_obligation o
             WHERE o.target_id=t.target_id AND o.dataset=t.dataset AND o.scenario=t.scenario
             AND o.window_start=%s AND o.window_end=%s),
            t.contract_version,%s
        FROM ops.delivery_target t
        WHERE t.enabled AND t.scenario='baseline' AND t.dataset='settlements'
        ORDER BY t.target_id
        """,
        (key, start, end, start, end, key),
    )
    if queued.rowcount < 1:
        raise ValueError("No hay receptores habilitados para liquidaciones")


def reconcile(db, target, key):
    from uuid import UUID, uuid5

    from psycopg.types.json import Jsonb

    key = str(UUID(str(key)))

    # El ledger de Gold y la obligación se confirmaron juntos. El puntero puede
    # haber avanzado desde entonces y la entrega conserva el identificador original.
    status = target.execute(
        "SELECT status FROM ops.gold_release WHERE release_id=%s", (key,)
    ).fetchone()
    if status != ("CERTIFIED",):
        raise ValueError("No se confirmó la release para reconciliación")
    rows = target.execute(
        """SELECT target_id,contract_version FROM ops.delivery_obligation
           WHERE release_id=%s AND publication_id=%s ORDER BY target_id""",
        (key, key),
    ).fetchall()
    if not rows:
        raise ValueError("No hay obligaciones para la release de liquidaciones")
    with db.transaction():
        for row in rows:
            db.execute(
                """INSERT INTO control.release_delivery(publication_id,target_id,contract_version)
                VALUES (%s,%s,%s) ON CONFLICT DO NOTHING""",
                (key, *row),
            )
        db.execute(
            """INSERT INTO control.metadata_outbox(event_id,entity_key,event_type,payload)
            VALUES (%s,'gold','GOLD_CERTIFIED',%s) ON CONFLICT DO NOTHING""",
            (uuid5(UUID(key), "gold"), Jsonb(dict(release_id=key))),
        )
    return key
