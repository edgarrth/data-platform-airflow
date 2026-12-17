"""P29. Retorno explícito, idempotente y auditable a vistas ya certificadas."""

from uuid import UUID, uuid5

from ..processing.plans import digest
from .model import MODEL_VERSION, RISK_VIEWS, VIEWS, views_for
from .release import ddl, lock


def request(conf):
    if set(conf) != {"action", "expected", "target", "reason"} or conf["action"] != "rollback":
        raise ValueError("Orden P29 inválida")
    expected, target = (str(UUID(conf[k])) for k in ("expected", "target"))
    reason = conf["reason"]
    if (
        expected == target
        or not isinstance(reason, str)
        or not reason.isprintable()
        or not 12 <= len(reason.strip()) <= 240
    ):
        raise ValueError("Solicitar una versión distinta y justificar el cambio")
    return expected, target, reason.strip()


def historical(db, expected, target):
    row = db.execute(
        """SELECT m.body,m.tests,m.catalog,r.ddl_sha256,r.contract_sha256,
            r.manifest_sha256,g.snapshots,g.checksum,g.counts,g.release_id::text
        FROM ops.semantic_release_ledger r
        JOIN ops.semantic_manifest m USING(semantic_release_id)
        JOIN ops.gold_release g ON g.release_id::text=r.gold_release_id AND g.publication_id=r.publication_id
        JOIN ops.publication_ledger l ON l.publication_id=g.publication_id AND l.release_id=r.gold_release_id AND l.checksum=g.checksum
        JOIN ops.semantic_manifest prev ON prev.semantic_release_id=%s
        WHERE r.status='CERTIFIED' AND g.status='CERTIFIED' AND r.model_version=%s
        AND m.published_at < prev.published_at AND m.validated_at IS NOT NULL
        AND m.acknowledged_at IS NOT NULL AND r.semantic_release_id=%s""",
        (expected, MODEL_VERSION, target),
    ).fetchone()
    if not row:
        raise ValueError("Destino histórico sin certificación completa")
    body, tests, refs, schema, contract, sha, snapshots, checksum, counts, gold = row
    if (
        sha != digest(body)
        or body["semantic_release_id"] != target
        or body["gold_release_id"] != gold
        or body["snapshot_ids"] != snapshots
        or body["model_version"] != MODEL_VERSION
        or checksum != digest(snapshots)
        or schema != ddl(db, include_risk=views_for(snapshots) != VIEWS)
        or contract != digest(VIEWS)
        or schema.hex() != body["ddl_sha256"]
        or contract.hex() != body["contract_sha256"]
        or set(tests) != set(views_for(snapshots))
        or set(refs) != set(tests)
        or str(
            uuid5(
                UUID(gold),
                digest({k: v for k, v in body.items() if k != "semantic_release_id"}).hex(),
            )
        )
        != target
    ):
        raise ValueError("Firma, contrato o prueba histórica divergente")
    return tests, refs, counts


def rollback(db, conf, run, active_refs):
    expected, target, reason = request(conf)
    with db.transaction():
        lock(db)
        current = db.execute(
            "SELECT semantic_release_id FROM ops.active_semantic_release WHERE model='payments' FOR UPDATE"
        ).fetchone()
        prior = db.execute(
            "SELECT source_release_id,target_release_id,reason FROM ops.semantic_rollback WHERE run_id=%s",
            (run,),
        ).fetchone()
        if prior:
            if current == (target,) and prior == (expected, target, reason):
                return target
            raise ValueError("Orden de rollback reutilizada")
        if current != (expected,):
            raise ValueError("STALE_RELEASE")
        tests, refs, counts = historical(db, expected, target)
        if not set(VIEWS) <= active_refs.keys() or any(
            refs[v]["source"] != active_refs[v]["source"] for v in refs.keys() & active_refs.keys()
        ):
            raise ValueError("Linaje incompatible")
        db.execute(
            "INSERT INTO ops.semantic_rollback(run_id,source_release_id,target_release_id,reason) VALUES(%s,%s,%s,%s)",
            (run, expected, target, reason),
        )
        db.execute(
            "UPDATE ops.active_semantic_release SET semantic_release_id=%s WHERE model='payments' AND semantic_release_id=%s",
            (target, expected),
        )
        db.execute(
            "UPDATE ops.semantic_manifest SET acknowledged_at=NULL WHERE semantic_release_id=%s",
            (target,),
        )
        for name, (dataset, _) in views_for(counts).items():
            rows = db.execute(f"SELECT count(*) FROM semantic.{name}").fetchone()[0]
            if (
                not rows
                or rows != tests[name]
                or (
                    name not in RISK_VIEWS
                    and name != "merchant_directory"
                    and rows != counts[dataset]
                )
            ):
                raise ValueError("Falta una proyección histórica " + name)
    return target
