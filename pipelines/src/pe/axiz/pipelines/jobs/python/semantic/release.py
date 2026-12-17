"""P28/P29. Un único puntero selecciona las vistas certificadas y el visor."""

from pathlib import Path
from uuid import UUID, uuid5

import psycopg
from psycopg.types.json import Jsonb

from ..governance.fields import RISK_EVALUATION_MART
from ..processing.plans import digest
from .model import MODEL_VERSION, RISK_VIEWS, VIEWS, views_for


def connection(reader=False):
    role = "semantic_reader" if reader else "semantic_publisher"
    return psycopg.connect(
        host="postgres-platform",
        dbname="warehouse",
        user=role,
        password=Path("/run/secrets", role).read_text().strip(),
        connect_timeout=8,
        autocommit=True,
    )


def lock(db):
    for name in ("edep.gold.release", "edep.semantic.release"):
        db.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s,0))", (name,))


def identity(db):
    row = db.execute("""SELECT r.release_id::text,r.publication_id,r.snapshots,r.counts,r.checksum,r.activated_at
    FROM ops.active_release a JOIN ops.gold_release r ON r.release_id::text=a.release_id AND a.publication_id=r.publication_id
    JOIN ops.publication_ledger l ON l.publication_id=r.publication_id AND l.release_id=a.release_id AND l.checksum=r.checksum
    WHERE a.dataset='payments' AND r.status='CERTIFIED'""").fetchone()
    if not row or digest(row[2]) != row[4] or set(row[2]) != set(row[3]):
        raise ValueError("Gold sin certificar o con checksum divergente")
    return row


def ddl(db, *, include_risk=False):
    definitions = db.execute("""SELECT n.nspname,c.relname,pg_get_viewdef(c.oid),c.reloptions,pg_get_userbyid(c.relowner)
    FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
    WHERE n.nspname IN ('semantic','semantic_candidate','semantic_source') AND c.relkind='v'
    ORDER BY 1,2""").fetchall()
    available = {**VIEWS, **RISK_VIEWS} if include_risk else VIEWS
    if not include_risk:
        definitions = [entry for entry in definitions if entry[1] not in RISK_VIEWS]
    if len(definitions) != 3 * len(available) + 2 or any(
        "security_barrier=true" not in (opts or [])
        or (schema != "semantic_source" and owner != "semantic_owner")
        for schema, _, _, opts, owner in definitions
    ):
        raise ValueError("Propiedad o barrera de vistas incompatible")
    for schema in ("semantic", "semantic_candidate"):
        for name, (_, fields) in available.items():
            signature = db.execute(
                """SELECT attname,format_type(atttypid,atttypmod) FROM pg_attribute
            WHERE attrelid=%s::regclass AND attnum>0 AND NOT attisdropped ORDER BY attnum""",
                (schema + "." + name,),
            ).fetchall()
            if signature != [(key, v[1]) for key, v in fields.items()]:
                raise ValueError("Contrato de columnas incompatible " + name)
    return digest(definitions)


def manifest(db):
    gold, publication, snapshots, counts, _, activated = identity(db)
    selected = views_for(snapshots)
    schema = ddl(db, include_risk=selected != VIEWS)
    body = dict(
        model_id="payments",
        model_version=MODEL_VERSION,
        gold_release_id=gold,
        snapshot_ids=snapshots,
        ddl_sha256=schema.hex(),
        contract_sha256=digest(VIEWS).hex(),
        as_of=activated.isoformat(),
        metadata_refs=["edep_pg.warehouse.semantic." + name for name in selected],
    )
    if selected != VIEWS:
        body["risk_contract_sha256"] = digest(
            {key: selected[key] for key in RISK_VIEWS if key in selected}
        ).hex()
    key = str(uuid5(UUID(gold), digest(body).hex()))
    body["semantic_release_id"] = key
    return key, body, publication, counts


def build(db):
    with db.transaction():
        lock(db)
        key, body, publication, _ = manifest(db)
        db.execute(
            """INSERT INTO ops.semantic_release_ledger(semantic_release_id,gold_release_id,publication_id,
        model_version,ddl_sha256,contract_sha256,manifest_uri,manifest_sha256,status)
        VALUES(%s,%s,%s,%s,%s,%s,%s,%s,'CANDIDATE') ON CONFLICT DO NOTHING""",
            (
                key,
                body["gold_release_id"],
                publication,
                MODEL_VERSION,
                bytes.fromhex(body["ddl_sha256"]),
                digest(VIEWS),
                "postgresql://warehouse/ops.semantic_manifest/" + key,
                digest(body),
            ),
        )
        db.execute(
            "INSERT INTO ops.semantic_manifest(semantic_release_id,body) VALUES(%s,%s) ON CONFLICT DO NOTHING",
            (key, Jsonb(body)),
        )
        db.execute(
            """INSERT INTO ops.semantic_proposal VALUES('payments',%s)
        ON CONFLICT(model) DO UPDATE SET semantic_release_id=excluded.semantic_release_id""",
            (key,),
        )
        verify(db, key)
    return key


def verify(db, key=None, validated=False):
    current, body, _, counts = manifest(db)
    row = db.execute(
        """SELECT m.body,r.manifest_sha256,m.validated_at,r.ddl_sha256,r.contract_sha256
       FROM ops.semantic_proposal p JOIN ops.semantic_release_ledger r USING(semantic_release_id)
       JOIN ops.semantic_manifest m USING(semantic_release_id)
       WHERE p.model='payments' AND r.semantic_release_id=%s AND r.status IN ('CANDIDATE','CERTIFIED')""",
        (current,),
    ).fetchone()
    if (
        (key and current != key)
        or not row
        or row[0] != body
        or row[1] != digest(body)
        or row[3].hex() != body["ddl_sha256"]
        or row[4] != digest(VIEWS)
        or (validated and not row[2])
    ):
        raise ValueError("STALE_RELEASE")
    return current, counts


def checks(db, key):
    with db.transaction():
        lock(db)
        _, counts = verify(db, key)
        results = {}
        model_rows = 0
        for name, (dataset, _) in views_for(counts).items():
            if name in RISK_VIEWS:
                observed, modeled = db.execute(
                    f"""SELECT count(*) FILTER (WHERE model_version IS NULL),
                               count(*) FILTER (WHERE model_version IS NOT NULL)
                        FROM semantic_candidate.{name}"""
                ).fetchone()
                total = observed + modeled
                model_rows += modeled
            else:
                total = observed = db.execute(
                    f"SELECT count(*) FROM semantic_candidate.{name}"
                ).fetchone()[0]
            if not total or (name != "merchant_directory" and observed != counts[dataset]):
                raise ValueError("Cardinalidad divergente en " + name)
            results[name] = total
            if (
                name in RISK_VIEWS
                and db.execute(
                    f"""WITH risk AS (SELECT * FROM semantic_candidate.{name})
                    SELECT 1 FROM risk
                    WHERE observations IS NULL OR mature_observations IS NULL OR horizon_days IS NULL
                       OR cohort_date IS NULL OR cohort_end IS NULL OR as_of IS NULL
                       OR (model_version IS NULL AND (observations<=0 OR adverse_outcomes IS NULL))
                       OR (model_version IS NOT NULL AND
                           (inference_channel IS NULL OR inference_channel NOT IN ('BATCH','REALTIME')
                            OR evaluation_revision IS NULL OR evaluation_revision<1 OR state IS NULL
                            OR state NOT IN ('HEALTHY','DEGRADED','CRITICAL','INSUFFICIENT_DATA')))
                       OR mature_observations>observations OR adverse_outcomes>mature_observations
                       OR exposure_at_risk>exposure OR observed_adverse_rate NOT BETWEEN 0 AND 1
                       OR weighted_probability NOT BETWEEN 0 AND 1 OR fpr NOT BETWEEN 0 AND 1
                       OR (model_version IS NULL AND (mature_observations=0)<>(observed_adverse_rate IS NULL))
                       OR cohort_end<cohort_date OR cohort_end>as_of
                    UNION ALL
                    SELECT 1 FROM risk WHERE model_version IS NOT NULL
                    GROUP BY model_version,inference_channel,cohort_date,cohort_end,horizon_days
                    HAVING count(*)>1 LIMIT 1"""
                ).fetchone()
            ):
                raise ValueError("Indicadores de riesgo divergentes " + name)
        if model_rows != counts.get(RISK_EVALUATION_MART, 0):
            raise ValueError("Faltan cohortes de evaluaciones certificadas")
        if db.execute("""SELECT 1 FROM semantic_candidate.payment_activity p
            LEFT JOIN semantic_candidate.merchant_directory m USING(merchant_id)
            GROUP BY p.transaction_id HAVING count(m.merchant_id)<>1 LIMIT 1""").fetchone():
            raise ValueError("Relación de comercio incompatible")
        for source, mart, cols in [
            (
                "SELECT business_date,currency,count(*),sum(captured_amount) FROM semantic_candidate.payment_activity WHERE payment_status='CAPTURED' GROUP BY 1,2",
                "daily_payment_metrics",
                "captured_count,captured_volume",
            ),
            (
                "SELECT business_date,currency,count(*) FILTER (WHERE eligible_flag),count(*) FILTER (WHERE approved_flag) FROM semantic_candidate.authorization_activity GROUP BY 1,2",
                "daily_payment_metrics",
                "eligible_authorizations,approved_authorizations",
            ),
            (
                "SELECT business_date,currency,sum(captured_count),sum(captured_volume) FROM semantic_candidate.merchant_performance GROUP BY 1,2",
                "daily_payment_metrics",
                "captured_count,captured_volume",
            ),
        ]:
            if db.execute(f"""WITH facts AS ({source}),totals AS (SELECT business_date,currency,{cols} FROM semantic_candidate.{mart})
            (SELECT * FROM facts EXCEPT ALL SELECT * FROM totals) UNION ALL
            (SELECT * FROM totals EXCEPT ALL SELECT * FROM facts) LIMIT 1""").fetchone():
                raise ValueError("Inconsistencia entre hechos y agregados")
        if db.execute(
            "SELECT 1 FROM semantic_candidate.settlement_reconciliation WHERE reconciliation_gap IS DISTINCT FROM 0 LIMIT 1"
        ).fetchone():
            raise ValueError("Diferencias sin explicar")
        with connection(True) as reader:
            if reader.execute("""SELECT EXISTS(SELECT FROM pg_namespace WHERE nspname NOT IN
            ('semantic','pg_catalog','information_schema','public') AND has_schema_privilege(oid,'USAGE'))
            OR EXISTS(SELECT FROM pg_database WHERE datname<>'warehouse' AND datallowconn AND has_database_privilege(oid,'CONNECT'))
            OR has_database_privilege('warehouse','TEMP') OR current_setting('transaction_read_only')<>'on'
            OR EXISTS(SELECT FROM pg_auth_members WHERE member=current_user::regrole)""").fetchone()[
                0
            ]:
                raise PermissionError("El lector excede el contrato")
            for schema in (
                "semantic_candidate",
                "semantic_source",
                "gold_store",
                "ops",
                "secure_preview",
            ):
                if reader.execute("SELECT has_schema_privilege(%s,'USAGE')", (schema,)).fetchone()[
                    0
                ]:
                    raise PermissionError(schema)
        return results


def certify(db, key, tests, refs):
    with db.transaction():
        lock(db)
        _, counts = verify(db, key)
        if set(tests) != set(views_for(counts)) or set(refs) != set(tests):
            raise ValueError("Evidencias incompletas")
        db.execute(
            """UPDATE ops.semantic_manifest SET tests=%s,catalog=%s,validated_at=clock_timestamp()
        WHERE semantic_release_id=%s AND published_at IS NULL""",
            (Jsonb(tests), Jsonb(refs), key),
        )
    return key


def activate(db, key, refs):
    with db.transaction():
        lock(db)
        _, counts = verify(db, key, True)
        row = db.execute(
            """SELECT catalog,tests,published_at,validated_at>clock_timestamp()-interval '1 hour'
        FROM ops.semantic_manifest WHERE semantic_release_id=%s FOR UPDATE""",
            (key,),
        ).fetchone()
        if row[0] != refs or set(row[1]) != set(views_for(counts)) or (not row[2] and not row[3]):
            raise ValueError("Evidencia vencida o divergente")
        if row[2]:
            if not db.execute(
                "SELECT 1 FROM ops.active_semantic_release WHERE model='payments' AND semantic_release_id=%s",
                (key,),
            ).fetchone():
                raise ValueError("Reactivación no autorizada")
            return key
        db.execute(
            "UPDATE ops.semantic_release_ledger SET status='CERTIFIED',committed_at=clock_timestamp() WHERE semantic_release_id=%s AND status='CANDIDATE'",
            (key,),
        )
        db.execute(
            """INSERT INTO ops.active_semantic_release VALUES('payments',%s)
        ON CONFLICT(model) DO UPDATE SET semantic_release_id=excluded.semantic_release_id""",
            (key,),
        )
        db.execute(
            "UPDATE ops.semantic_manifest SET published_at=clock_timestamp() WHERE semantic_release_id=%s",
            (key,),
        )
    return key
