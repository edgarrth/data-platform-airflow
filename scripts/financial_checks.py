"""Comprobaciones de lectura de P26/P28/P29 dentro del worker de cada modalidad."""

import json
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal

GRAINS = {
    "payment_activity": "transaction_id",
    "authorization_activity": "authorization_id",
    "merchant_directory": "merchant_id",
    "daily_payment_metrics": "business_date,currency",
    "merchant_performance": "business_date,currency,merchant_id",
    "settlement_reconciliation": "business_date,currency,merchant_id",
    "dispute_metrics": "capture_cohort_date,currency,merchant_id",
}
# No se usan las expresiones del compilador ni los marts en el cálculo de referencia.
DIRECT = {
    "authorization_approval_rate": """SELECT currency,100.0*count(*) FILTER(WHERE approved_flag)
        /nullif(count(*) FILTER(WHERE eligible_flag),0) FROM semantic.authorization_activity""",
    "captured_payment_count": "SELECT currency,count(*) FROM semantic.payment_activity",
    "captured_payment_volume": "SELECT currency,sum(captured_amount) FROM semantic.payment_activity",
    "average_ticket": "SELECT currency,avg(captured_amount) FROM semantic.payment_activity",
    "active_merchants": "SELECT currency,count(distinct merchant_id) FROM semantic.payment_activity",
    "net_settlement_amount": "SELECT currency,sum(net_settlement) FROM semantic.merchant_performance",
    "chargeback_rate": """SELECT currency,sum(final_chargeback_count)*100.0/
        nullif(sum(cohort_captured_count),0) FROM semantic.dispute_metrics""",
    "reconciliation_gap": "SELECT currency,sum(reconciliation_gap) FROM semantic.settlement_reconciliation",
}


def ratio(numerator, denominator):
    return Decimal(numerator) / denominator if denominator else None


def reference(db, gold, start, end):
    # Se excluyen por construcción nombres, cuentas y material criptográfico.
    args = (gold, start, end)
    sql = """FROM gold_store.projection WHERE release_id=%s
        AND (payload->>'business_date')::date >= %s AND (payload->>'business_date')::date < %s"""
    results = {}
    for currency in ("PEN", "USD"):
        values = (*args, currency)
        clause = sql + " AND payload->>'currency'=%s AND dataset="
        approved, total = db.execute(
            "SELECT count(*) FILTER(WHERE payload->>'status'='APPROVED'),count(*) "
            + clause
            + "'fct_authorizations'",
            values,
        ).fetchone()
        payments, distinct_ids, amount, merchants = db.execute(
            """SELECT count(*),count(distinct payload->>'transaction_id'),
            sum((payload->>'amount')::numeric),count(distinct payload->>'merchant_id') """
            + clause
            + "'fct_payments' AND payload->>'status'='CAPTURED'",
            values,
        ).fetchone()
        losses = db.execute(
            "SELECT count(*) " + clause + "'fct_disputes' AND payload->>'status'='LOST'", values
        ).fetchone()[0]
        net, gap = db.execute(
            """SELECT sum(net_current),sum(net_current-net_expected-post_adjustment_total)
            FROM gold_store.fct_settlements WHERE gold_release_id=%s
            AND business_date>=%s AND business_date<%s AND currency=%s""",
            values,
        ).fetchone()
        if (
            payments != distinct_ids
            or not all((payments, merchants, total))
            or net is None
            or gap != 0
        ):
            raise ValueError("Grano, cobertura o conciliación Gold inválidos")
        results[currency] = dict(
            authorization_approval_rate=ratio(100 * approved, total),
            captured_payment_count=distinct_ids,
            captured_payment_volume=amount,
            average_ticket=ratio(amount, distinct_ids),
            active_merchants=merchants,
            net_settlement_amount=net,
            chargeback_rate=ratio(100 * losses, distinct_ids),
            reconciliation_gap=gap,
        )
    return results


def compare(rows, expected):
    if len(rows) != len(expected) or dict(rows).keys() != expected.keys():
        raise ValueError("Monedas duplicadas o ausentes")
    for currency, observed in rows:
        value = expected[currency]
        if (
            value is None
            or observed is None
            or not Decimal(observed).is_finite()
            or abs(Decimal(observed) - value) > Decimal("1e-10")
        ):
            raise ValueError("El valor difiere del cálculo sobre hechos")


def views(reader, context):
    from pe.axiz.pipelines.jobs.python.semantic import catalog, release

    key = context["semantic_release_id"]
    with release.connection() as db, db.transaction():
        db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        _, counts = release.verify(db, key, True)
        row = db.execute(
            """SELECT m.tests FROM ops.active_semantic_release a
            JOIN ops.semantic_release_ledger l USING(semantic_release_id)
            JOIN ops.semantic_manifest m USING(semantic_release_id)
            JOIN ops.gold_release g ON g.release_id::text=l.gold_release_id AND g.publication_id=l.publication_id
            WHERE a.model='payments' AND a.semantic_release_id=%s AND g.release_id=%s
            AND l.status='CERTIFIED' AND l.committed_at IS NOT NULL
            AND m.acknowledged_at>=m.published_at AND m.published_at>=m.validated_at""",
            (key, context["gold_release_id"]),
        ).fetchone()
        if not row or set(row[0]) != set(GRAINS):
            raise ValueError("Publicación incompleta")
    refs = catalog.inspect(key, active=True)
    if set(refs) != set(GRAINS):
        raise ValueError("Linaje incompleto")
    for name, fields in GRAINS.items():
        total, distinct, valid = reader.execute(
            f"SELECT count(*),count(distinct ({fields})),count(*) FILTER(WHERE ({fields}) IS NOT NULL) FROM semantic.{name}"
        ).fetchone()
        source, columns = release.VIEWS[name]
        if (
            not total
            or total != distinct
            or total != valid
            or total != row[0][name]
            or (name != "merchant_directory" and total != counts[source])
        ):
            raise ValueError("Granularidad incompatible " + name)
        refs[name].update(rows=total, grain=fields, columns=list(columns))
    return refs


def queries(reader, db, context):
    from pe.axiz.pipelines.jobs.python.semantic import engine

    key = context["semantic_release_id"]
    gold = context["gold_release_id"]
    role = "semantic_reader"
    first, end = db.execute(
        """SELECT min((payload->>'business_date')::date),
        max((payload->>'business_date')::date)+1 FROM gold_store.projection
        WHERE dataset='fct_payments' AND release_id=%s""",
        (gold,),
    ).fetchone()
    if not first or (end - first).days < 2:
        raise ValueError("Historial insuficiente")
    positive = []
    for start in (first, first + timedelta(days=(end - first).days // 2)):
        values = reference(db, gold, start, end)
        for metric, sql in DIRECT.items():
            day = "capture_cohort_date" if metric == "chargeback_rate" else "business_date"
            clause = f" WHERE {day}>=%s AND {day}<%s"
            if "semantic.payment_activity" in sql:
                clause += " AND payment_status='CAPTURED'"
            direct = reader.execute(sql + clause + " GROUP BY currency", (start, end)).fetchall()
            result = engine.execute(reader, engine.Intent(metric, start, end, key), role)
            expected = {c: v[metric] for c, v in values.items()}
            compare(direct, expected)
            compare(result["rows"], expected)
            positive.append(
                dict(
                    metric=metric,
                    start=start,
                    end=end,
                    expected=expected,
                    direct=dict(direct),
                    observed=dict(result["rows"]),
                    fingerprint=result["fingerprint"],
                )
            )
    base = engine.Intent("average_ticket", first, end, key)
    empty = replace(base, start=end, end=end + timedelta(days=1), dimensions=(), currency="PEN")
    if engine.execute(reader, empty, role)["rows"] != [(None,)]:
        raise ValueError("Denominador cero")
    negative = []
    for intent, error in (
        (replace(base, metric="ventas"), "AMBIGUOUS_TERM"),
        (replace(base, dimensions=()), "AMBIGUOUS_CURRENCY"),
        (replace(base, dimensions=("currency", "customer_id")), "UNSUPPORTED_DIMENSION"),
        (replace(base, release="obsolete"), "STALE_RELEASE"),
        (replace(base, limit=1001), "QUERY_BUDGET_EXCEEDED"),
        (replace(base, currency="EUR"), "INVALID_PARAMETER"),
    ):
        try:
            engine.execute(reader, intent, role)
        except ValueError as exc:
            if str(exc) == error:
                negative.append(error)
                continue
            raise
        raise ValueError("Se esperaba " + error)
    return dict(positive=positive, negative=negative, zero_denominator="NULL")


def main():
    from pe.axiz.pipelines.jobs.python.governance.gate import required_counts, resolve, verified
    from pe.axiz.pipelines.jobs.python.semantic import engine, release
    from pe.axiz.pipelines.jobs.spark.runtime import control, warehouse

    with release.connection(True) as reader, warehouse() as db, db.transaction():
        db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        context = engine.describe_model(reader)
        with control() as registry, registry.transaction():
            registry.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            cut = resolve(registry)
            if not verified(registry, cut) or cut["release"] != context["gold_release_id"]:
                raise ValueError("Faltan comprobaciones de gobierno del corte activo")
            governance = required_counts(registry, cut)
        published = views(reader, context)
        result = queries(reader, db, context)
        if engine.describe_model(reader) != context:
            raise ValueError("La publicación cambió durante la lectura")
        print(
            json.dumps(
                dict(
                    semantic=context["semantic_release_id"],
                    gold=context["gold_release_id"],
                    governance=governance,
                    views=published,
                    queries=result,
                ),
                default=str,
            )
        )


if __name__ == "__main__":
    main()
