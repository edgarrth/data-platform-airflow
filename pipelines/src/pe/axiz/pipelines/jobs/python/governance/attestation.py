"""Evidencia independiente por release. Sólo referencias y metadatos, nunca filas ni tokens."""

from psycopg.types.json import Jsonb

from ..processing.plans import digest
from . import source_assets
from .bindings import schema_signature
from .inventory import BASE, column, metadata
from .lineage import EDGES, links


def quality_evidence(db, plan, batches):
    rows = db.execute(
        """SELECT m.batch_id,m.quality_plan_id,q.dimension,q.expected,q.observed,
        q.passed,q.failed,q.complete,q.critical_failures,q.gate
        FROM control.silver_quality_plan m JOIN ops_reporting.quality_coverage q
        ON q.plan_id=m.quality_plan_id AND q.batch_id=m.batch_id
        WHERE m.silver_plan_id=%s ORDER BY m.batch_id,q.dimension""",
        (plan,),
    ).fetchall()
    evidence = {}
    for batch, key, dimension, expected, observed, passed, failed, complete, blocking, gate in rows:
        if (
            not complete
            or blocking
            or gate != "APPROVED"
            or expected != observed
            or not expected
            or passed + failed != expected
        ):
            raise ValueError("Evaluación de calidad incompleta o bloqueante")
        group = evidence.setdefault(str(batch), dict(plan=str(key), dimensions={}))
        if dimension in group["dimensions"] or group["plan"] != str(key):
            raise ValueError("Plan de calidad ambiguo")
        group["dimensions"][dimension] = dict(expected=expected, passed=passed, failed=failed)
    if (
        not batches
        or set(evidence) != set(batches)
        or any(len(x["dimensions"]) != 6 for x in evidence.values())
    ):
        raise ValueError("Cobertura incompleta de lotes o dimensiones")
    return evidence


def provenance(db, release):
    inputs = db.execute(
        "SELECT silver FROM control.gold_candidate WHERE release_id=%s", (release,)
    ).fetchone()[0]
    origins = {}
    for item in inputs.values():
        source, sha, snapshots = db.execute(
            """SELECT p.inputs,p.input_hash,c.snapshots FROM control.silver_plan p
            JOIN control.silver_commit c USING(plan_id) WHERE p.plan_id=%s""",
            (item["plan"],),
        ).fetchone()
        if digest(source) != sha or snapshots != item["snapshots"]:
            raise ValueError("Corte Silver inconsistente")
        for table in snapshots:
            origin = dict(
                plan=item["plan"],
                input_hash=sha.hex(),
                parents=source["snapshots"],
                batches={
                    name: [b["batch"] for b in data]
                    for name, data in source["publications"].items()
                },
                windows={
                    name: [w["window_id"] for w in data] for name, data in source["streams"].items()
                },
            )
            if table == "authorizations":
                origin["postgresql"] = source_assets.verified_inputs(
                    db,
                    source["publications"]["authorizations"],
                    source["streams"]["authorizations"],
                )
            origins["silver." + table] = origin
    settlement = origins["silver.settlements"]
    settlement["quality"] = quality_evidence(
        db, settlement["plan"], settlement["batches"]["settlements"]
    )
    return origins


def business(item):
    result = {k: sorted(x["id"] for x in item[k]) for k in ("owners", "domains", "dataProducts")}
    result["terms"] = {
        name: sorted(t["tagFQN"] for t in entity.get("tags", []))
        for name, entity in [("_table", item), *((c["name"], c) for c in item["columns"])]
    }
    return result


def proof(db, release, names, assets, contracts):
    physical = {}
    origins = provenance(db, release)
    for name, fields in metadata(names):
        item = assets[name]
        expected = {"columns": [column(field) for field in fields]}
        if (
            item["fullyQualifiedName"] != BASE + name
            or item.get("tableType") != "Iceberg"
            or item.get("description")
            != f"Tabla {name.split('.')[0]} de pagos sintéticos. Snapshot Iceberg {names[name]}."
            or schema_signature(expected) != schema_signature(item)
        ):
            raise ValueError("OpenMetadata difiere de Polaris en " + name)
        source = origins[name] if name.startswith("silver.") else dict(release=release)
        physical[name] = dict(
            snapshot=names[name],
            asset_id=item["id"],
            contract_id=contracts[name],
            schema_hash=digest(fields).hex(),
            source=source,
        )
    if physical.keys() != names.keys() or set(origins) != {
        n for n in names if n.startswith("silver.")
    }:
        raise ValueError("Inventario parcial")
    logical = [dict(source=a, target=b, columns=links(assets[a], assets[b])) for a, b in EDGES]
    return dict(
        physical=physical,
        logical=logical,
        business={n: business(item) for n, item in assets.items()},
    )


def attest(db, names, assets, contracts, *, write):
    from .gate import resolve

    ctx = resolve(db)
    if not ctx or ctx["hash"] != digest(names).hex():
        raise ValueError("Corte sustituido durante la lectura")
    evidence = proof(db, ctx["release"], names, assets, contracts)
    key = (ctx["release"], digest(names), digest(evidence))
    if resolve(db) != ctx:
        raise ValueError("Candidato sustituido durante la verificación")
    if write:
        db.execute(
            """INSERT INTO control.catalog_attestation(release_id,snapshot_hash,proof_hash,proof)
            VALUES(%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
            (*key, Jsonb(evidence)),
        )
    saved = db.execute(
        """SELECT proof FROM control.catalog_attestation WHERE release_id=%s
        AND snapshot_hash=%s AND proof_hash=%s""",
        key,
    ).fetchone()
    if not saved or digest(saved[0]) != key[2]:
        raise ValueError("Evidencia de gobierno ausente o alterada")
