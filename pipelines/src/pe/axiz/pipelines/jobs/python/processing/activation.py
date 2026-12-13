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
    revalidate(db, key)
    with target.transaction():
        target.execute("SELECT pg_advisory_xact_lock(hashtextextended('edep.gold.release',0))")
        start, end = validate(db, target, key)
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
        target.execute(
            """INSERT INTO ops.delivery_obligation
         SELECT %s,'sftp_out','settlements','baseline',%s,%s,coalesce(max(revision),0)+1,'1',%s FROM ops.delivery_obligation
         WHERE target_id='sftp_out' AND scenario='baseline' AND dataset='settlements' AND window_start=%s AND window_end=%s""",
            (key, start, end, key, start, end),
        )
        return key


def reconcile(db, target, key):
    from uuid import UUID, uuid5

    from psycopg.types.json import Jsonb

    row = target.execute(
        """SELECT target_id,contract_version FROM ops.delivery_obligation o JOIN ops.active_release a USING(publication_id)
      WHERE a.release_id=%s AND a.dataset='payments'""",
        (key,),
    ).fetchone()
    if not row:
        raise ValueError("No se confirmó la obligación de entrega")
    with db.transaction():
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
