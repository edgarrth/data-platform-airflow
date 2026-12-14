"""Controles independientes de consultas semánticas sobre las vistas activas."""

import json
from collections import defaultdict
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from uuid import uuid4

from pe.axiz.pipelines.jobs.python.semantic import engine
from pe.axiz.pipelines.jobs.python.semantic.regression import exercise
from pe.axiz.pipelines.jobs.python.semantic.release import connection


def inspect(db):
    key = engine.describe_model(db)["semantic_release_id"]
    regression = exercise(key, active=True)
    start, end = db.execute(
        "SELECT min(business_date),max(business_date)+1 FROM semantic.daily_payment_metrics"
    ).fetchone()
    facts = db.execute("""SELECT business_date,currency,merchant_id,captured_amount
        FROM semantic.payment_activity WHERE payment_status='CAPTURED'""").fetchall()
    daily, monthly, total, by_merchant = [defaultdict(Decimal) for _ in range(4)]
    active = defaultdict(set)
    for day, currency, merchant, amount in facts:
        daily[currency, day] += amount
        monthly[currency, merchant, day.replace(day=1)] += amount
        total[currency,] += amount
        by_merchant[currency, merchant] += amount
        if day == end - timedelta(days=1):
            active[currency,].add(merchant)
    ranks, running, rolling = {}, {}, {}
    for cur in ("PEN", "USD"):
        values = sorted({value for (k, _), value in by_merchant.items() if k == cur}, reverse=True)
        for (currency, merchant), value in by_merchant.items():
            if currency == cur:
                ranks[cur, merchant] = values.index(value) + 1
        amounts = []
        for n in range((end - start).days):
            d = start + timedelta(days=n)
            amounts.append(daily[cur, d])
            running[cur, d] = sum(amounts)
            rolling[cur, d] = sum(amounts[-7:]) / len(amounts[-7:])
    expected = dict(
        daily_captured_volume_running_total=running,
        captured_volume_rolling_7d=rolling,
        period_end_active_merchants={k: len(v) for k, v in active.items()},
        merchant_monthly_volume_lod=monthly,
        currency_period_volume_lod=total,
        merchant_volume_rank=ranks,
    )
    result = {}
    for metric, oracle in expected.items():
        intent = engine.Intent(metric, start, end, key, engine.GRAINS[metric])
        actual = engine.execute(db, intent, "semantic_reader")["rows"]
        seen = {
            tuple(k.date() if type(k).__name__ == "datetime" else k for k in row[:-1]): row[-1]
            for row in actual
        }
        missing = set(oracle) - set(seen)
        extra = set(seen) - set(oracle)
        errors = sum(
            abs(Decimal(seen[k]) - oracle[k]) > Decimal("0.000000001")
            for k in set(oracle) & set(seen)
        )
        result[metric] = dict(
            expected=len(oracle),
            actual=len(actual),
            duplicates=len(actual) - len(seen),
            missing=len(missing),
            extra=len(extra),
            errors=errors,
        )
    base = engine.Intent("captured_payment_volume", start, end, key)
    negatives = []
    for intent, reason in [
        (replace(base, release=str(uuid4())), "STALE_RELEASE"),
        (replace(base, dimensions=()), "AMBIGUOUS_CURRENCY"),
        (replace(base, metric="sales"), "AMBIGUOUS_TERM"),
        (replace(base, limit=1001), "QUERY_BUDGET_EXCEEDED"),
        (replace(base, dimensions=("currency", "merchant_label")), "UNSUPPORTED_DIMENSION"),
        (replace(base, metric="merchant_volume_rank"), "UNSUPPORTED_GRAIN"),
    ]:
        try:
            engine.execute(db, intent, "semantic_reader")
        except ValueError as exc:
            if str(exc) != reason:
                raise
            negatives.append(reason)
        else:
            raise ValueError("El motor no rechazó una consulta incompatible")
    status = all(
        d["expected"] and not any(d[k] for k in ("duplicates", "missing", "extra", "errors"))
        for d in result.values()
    )
    return dict(
        release=key,
        facts=len(facts),
        regression=regression,
        negative=negatives,
        independent=result,
        status="PASS" if status else "FAILED",
    )


with connection(reader=True) as db:
    print(json.dumps(inspect(db)))
