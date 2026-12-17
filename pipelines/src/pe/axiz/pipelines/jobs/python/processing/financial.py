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


def reconciliation_state(conn, cut):
    return conn.execute(
        """SELECT r.reconciliation_id,r.outcome,r.emitted_at,
            EXISTS(SELECT 1 FROM control.gold_candidate g
                   WHERE g.reconciliation_id=r.reconciliation_id AND g.built_at IS NOT NULL)
        FROM control.financial_reconciliation r WHERE r.payments=%s AND r.settlements=%s""",
        (cut["payments"], cut["settlements"]),
    ).fetchone()


def ready_cut(conn, conf):
    cut = matching(conn)
    if not cut or ("recovery_cut" in conf and conf["recovery_cut"] != cut):
        return None
    state = reconciliation_state(conn, cut)
    return cut if not state or not (state[2] or state[3]) else None


def pending_cut(conn):
    cut = matching(conn)
    if not cut:
        return None
    # Dar tiempo a los dos productores para que se procese el evento nativo.
    old_enough = conn.execute(
        """SELECT count(*)=2 FROM control.silver_commit
        WHERE plan_id IN (%s,%s) AND committed_at <= clock_timestamp()-interval '2 minutes'""",
        (cut["payments"], cut["settlements"]),
    ).fetchone()[0]
    if not old_enough:
        return None
    state = reconciliation_state(conn, cut)
    if state and (state[1] != "PASS" or state[2] or state[3]):
        return None
    return cut


def can_publish(conn, cut, key):
    with conn.transaction():
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        if matching(conn) != cut:
            return False
        state = reconciliation_state(conn, cut)
        return bool(
            state and str(state[0]) == key and state[1] == "PASS" and not (state[2] or state[3])
        )


def confirm_publication(conn, key):
    row = conn.execute(
        """UPDATE control.financial_reconciliation
        SET emitted_at=coalesce(emitted_at, clock_timestamp())
        WHERE reconciliation_id=%s AND outcome='PASS' RETURNING emitted_at""",
        (key,),
    ).fetchone()
    if row is None:
        raise ValueError("No existe una conciliación aprobada que confirmar")
    return row[0]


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
        from ..governance.fields import RISK_MARTS
        from ..ml.datasets import verified_dataset

        historical = conn.execute(
            """SELECT dataset_id FROM ml_control.dataset
               WHERE step='P26' AND manifest->'catalog' ?& %s::text[]
               ORDER BY committed_at DESC,dataset_id DESC LIMIT 1""",
            (list(RISK_MARTS.values()),),
        ).fetchone()
        if historical:
            risk_id = historical[0]
            _, risk = verified_dataset(conn, risk_id)
            cuts["risk_history"] = dict(
                plan=str(risk_id),
                snapshots={},
                parents={},
                marts={name: risk[name]["snapshot"] for name in RISK_MARTS.values()},
            )
            measured = conn.execute(
                """SELECT c.publication_id,c.snapshot_id FROM ml_control.risk_aggregate_commit c
                   JOIN ml_control.risk_aggregate_plan p USING(publication_id)
                   ORDER BY c.committed_at DESC,c.publication_id DESC LIMIT 1"""
            ).fetchone()
            if measured:
                cuts["risk_evaluation"] = dict(
                    plan=str(measured[0]), snapshots={}, parents={}, source_snapshot=measured[1]
                )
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
