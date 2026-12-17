"""Registro de lecturas de vuelta en el catálogo por release exacta."""

from contextlib import closing

from . import (
    additional_sources,
    bronze_assets,
    column_checks,
    insights,
    source_assets,
    stream_assets,
)
from .catalog import Catalog
from .inventory import BASE, cuts, link, link_physical, sync
from .lineage import EDGES
from .profiling import PROFILES
from .results import QUALITY_CASE, contracts, quality

PROCESSES = {"G01": sync, "G02": link, "G03": quality, "G04": contracts}


def resolve(db):
    from ..processing.plans import digest

    row = db.execute("""SELECT release_id,snapshots,silver FROM control.gold_candidate
       WHERE built_at IS NOT NULL ORDER BY built_at DESC LIMIT 1""").fetchone()
    if not row:
        return None
    release, snapshots, inputs = row
    expected = {
        "silver." + name: s for item in inputs.values() for name, s in item["snapshots"].items()
    }
    expected.update({"gold." + name: s for name, s in snapshots.items()})
    if cuts(db) != expected:
        return None
    return dict(release=str(release), hash=digest(expected).hex(), tables=len(expected))


def synchronize(db, code):
    with closing(Catalog()) as client:
        result = PROCESSES[code](db, client)
        if code == "G04":
            insights.report(db, client)
    if code == "G01":
        tables, physical_assets, streams, origins = result
        return len(tables) + len(physical_assets) + 2 * len(streams) + origins
    return len(result) if isinstance(result, dict) else result


def required_counts(db, ctx):
    tests = db.execute(
        """SELECT count(*) FROM control.quality_result q
            JOIN control.quality_evaluation_plan p USING(plan_id) WHERE p.case_id=%s""",
        (QUALITY_CASE,),
    ).fetchone()[0]
    streams = len(stream_assets.committed(db))
    return {
        "G01": ctx["tables"]
        + bronze_assets.EXPECTED_ASSETS
        + 2 * streams
        + 1
        + additional_sources.EXPECTED_ASSETS,
        "G02": len(EDGES)
        + bronze_assets.EXPECTED_EDGES
        + streams
        + source_assets.EDGES
        + additional_sources.EXPECTED_EDGES,
        "G03": tests + len(PROFILES) + len(column_checks.RULES) if tests else 0,
        "G04": ctx["tables"],
    }


def record(db, code, ctx, n, run):
    if not ctx:
        return None
    with db.transaction():
        db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        if ctx != resolve(db):
            raise ValueError("Corte de gobierno sustituido")
        expected = required_counts(db, ctx)
        if n != expected[code] or n <= 0:
            raise ValueError("Falta evidencia de catálogo en " + code)
        db.execute(
            """INSERT INTO control.catalog_evidence(release_id,process,snapshot_hash,run_id,verified_count)
        VALUES (%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
            (ctx["release"], code, bytes.fromhex(ctx["hash"]), run, n),
        )
        if code == "G03":
            db.execute(
                """UPDATE control.metadata_outbox SET status='DELIVERED' WHERE event_type='QUALITY_RESULT'
               AND status='PENDING' AND event_id IN (SELECT q.evaluation_id FROM control.quality_result q
               JOIN control.quality_evaluation_plan p USING(plan_id) WHERE p.case_id=%s)""",
                (QUALITY_CASE,),
            )
        if code == "G02":
            db.execute(
                """UPDATE control.metadata_outbox SET status='DELIVERED' WHERE event_type='GOLD_CANDIDATE' AND event_id=%s""",
                (ctx["release"],),
            )
    return ctx


def revalidate(db, key):
    """P26 vuelve a leer Polaris y OM. Esta ruta nunca repara el catálogo."""
    context = resolve(db)
    if not verified(db, context) or context["release"] != key:
        raise ValueError("Evidencia de catálogo ausente o caducada")
    with closing(Catalog()) as client:
        names = {name for name in cuts(db) if name.startswith("silver.")}
        tables = {name: client.entity("tables", BASE + name) for name in sorted(names)}
        observed = link_physical(db, client, tables, write=False)
        if (
            observed != required_counts(db, context)["G02"] - len(EDGES)
            or contracts(db, client, write=False) != context["tables"]
            or not verified(db, context)
        ):
            raise ValueError("El catálogo cambió antes de certificar")


def verified(db, ctx):
    if not ctx or resolve(db) != ctx:
        return False
    rows = db.execute(
        """SELECT DISTINCT process,verified_count FROM control.catalog_evidence WHERE release_id=%s
        AND snapshot_hash=%s AND verified_at >= clock_timestamp()-interval '24 hours'""",
        (ctx["release"], bytes.fromhex(ctx["hash"])),
    ).fetchall()
    return set(required_counts(db, ctx).items()).issubset(rows)
