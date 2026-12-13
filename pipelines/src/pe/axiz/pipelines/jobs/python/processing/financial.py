"""P15 y P16. Los saldos nunca se suman entre monedas."""

from decimal import Decimal
from uuid import uuid4

from psycopg.types.json import Jsonb

from .plans import digest


def latest(conn):
    return {
        name: dict(plan=str(plan), snapshots=snapshots, parents=inputs["snapshots"])
        for name, plan, snapshots, inputs in conn.execute("""SELECT DISTINCT ON(p.dataset) p.dataset,p.plan_id,c.snapshots,p.inputs
              FROM control.silver_commit c JOIN control.silver_plan p USING(plan_id)
              ORDER BY p.dataset,p.revision DESC""").fetchall()
    }


def matching(conn):
    cuts = latest(conn)
    if (
        not {"payments", "settlements"} <= cuts.keys()
        or cuts["payments"]["snapshots"]["payments"] != cuts["settlements"]["parents"]["payments"]
    ):
        return None
    return {name: cuts[name]["plan"] for name in ("payments", "settlements")}


def totals(target, cut, name):
    if name == "payments":
        fields = "sum((payload->>'amount')::numeric),0,0,0,0"
        predicate = " AND payload->>'status'='CAPTURED'"
    elif name == "settlements":
        fields = """sum((payload->>'gross_amount')::numeric),sum((payload->>'fee')::numeric),
            sum((payload->>'included')::numeric),sum((payload->>'net_amount')::numeric),
            sum((payload->>'net_current')::numeric-(payload->>'post')::numeric)"""
        predicate = ""
    else:
        raise ValueError("Conjunto no permitido")
    rows = target.execute(
        f"""SELECT payload->>'business_date',payload->>'currency',count(*),{fields}
         FROM silver_store.projection WHERE publication_id=%s AND dataset=%s {predicate}
         GROUP BY 1,2 ORDER BY 1,2""",
        (cut[name], name),
    ).fetchall()
    return {day + "|" + currency: [str(v) for v in values] for day, currency, *values in rows}


def compare(payments, settlements):
    issues = []
    for key in sorted(set(payments) | set(settlements)):
        if key not in payments or key not in settlements:
            issues.append([key, "MISSING_SIDE"])
            continue
        count, gross, fee, included, net, current = map(Decimal, settlements[key])
        if (count, gross) != tuple(map(Decimal, payments[key][:2])):
            issues.append([key, "CAPTURE_MISMATCH"])
        if net != gross - fee + included or current != net:
            issues.append([key, "UNEXPLAINED_DELTA"])
    if not payments:
        issues.append(["*", "NO_PAYMENTS"])
    return dict(payments=payments, settlements=settlements, issues=issues)


def save(conn, cut, report):
    with conn.transaction():
        if matching(conn) != cut:
            raise ValueError("Corte sustituido")
        conn.execute(
            """INSERT INTO control.financial_reconciliation(reconciliation_id,payments,settlements,results,outcome)
            VALUES (%s,%s,%s,%s,%s) ON CONFLICT(payments,settlements) DO NOTHING""",
            (
                uuid4(),
                cut["payments"],
                cut["settlements"],
                Jsonb(report),
                "FAIL" if report["issues"] else "PASS",
            ),
        )
        key, stored = conn.execute(
            """SELECT reconciliation_id,results FROM control.financial_reconciliation
             WHERE payments=%s AND settlements=%s""",
            (cut["payments"], cut["settlements"]),
        ).fetchone()
        if stored != report:
            raise ValueError("El mismo corte cambió de contenido")
    if report["issues"]:
        raise ValueError("Diferencias de conciliación. Consultar ops_reporting.reconciliation")
    return str(key)


def candidate(conn):
    with conn.transaction():
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        cuts = latest(conn)
        if (
            not {"payments", "settlements", "references", "authorizations", "disputes"}
            <= cuts.keys()
        ):
            return None
        versions = {key: v for item in cuts.values() for key, v in item["snapshots"].items()}
        if any(
            versions.get(key) != v for item in cuts.values() for key, v in item["parents"].items()
        ):
            return None
        row = conn.execute(
            """SELECT reconciliation_id FROM control.financial_reconciliation WHERE payments=%s AND settlements=%s AND outcome='PASS'""",
            (cuts["payments"]["plan"], cuts["settlements"]["plan"]),
        ).fetchone()
        if not row:
            return None
        sha = digest(cuts)
        conn.execute(
            """INSERT INTO control.gold_candidate(release_id,reconciliation_id,silver,input_hash)
            VALUES (%s,%s,%s,%s) ON CONFLICT(input_hash) DO NOTHING""",
            (uuid4(), row[0], Jsonb(cuts), sha),
        )
        return str(
            conn.execute(
                "SELECT release_id FROM control.gold_candidate WHERE input_hash=%s", (sha,)
            ).fetchone()[0]
        )
