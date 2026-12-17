"""Intenciones de consulta de la PoC. El consumidor no proporciona texto SQL."""

from dataclasses import dataclass
from datetime import date, timedelta
from uuid import uuid4

from ..processing.plans import digest
from .guard import check
from .model import MODEL_VERSION, RISK_VIEWS, VIEWS, views_for

METRICS = {
    "authorization_approval_rate": (
        "daily_payment_metrics",
        "100*sum(approved_authorizations)/nullif(sum(eligible_authorizations),0)",
        "%",
    ),
    "captured_payment_count": ("payment_activity", "count(distinct transaction_id)", "pagos"),
    "captured_payment_volume": ("payment_activity", "sum(captured_amount)", "moneda"),
    "average_ticket": (
        "payment_activity",
        "sum(captured_amount)/nullif(count(distinct transaction_id),0)",
        "moneda",
    ),
    "net_settlement_amount": ("merchant_performance", "sum(net_settlement)", "moneda"),
    "chargeback_rate": (
        "dispute_metrics",
        "100*sum(final_chargeback_count)/nullif(sum(cohort_captured_count),0)",
        "%",
    ),
    "reconciliation_gap": ("settlement_reconciliation", "sum(reconciliation_gap)", "moneda"),
    "active_merchants": ("payment_activity", "count(distinct merchant_id)", "comercios"),
    "captured_volume_per_active_merchant": (
        "payment_activity",
        "sum(captured_amount)/nullif(count(distinct merchant_id),0)",
        "moneda",
    ),
    "settlement_to_capture_ratio": (
        "merchant_performance",
        "sum(net_settlement)/nullif(sum(captured_volume),0)",
        "razón",
    ),
    "daily_captured_volume_running_total": (
        "daily_payment_metrics",
        "sum(sum(captured_volume)) over(partition by currency order by business_date rows between unbounded preceding and current row)",
        "moneda",
    ),
    "captured_volume_rolling_7d": (
        "daily_payment_metrics",
        "avg(sum(captured_volume)) over(partition by currency order by business_date rows between 6 preceding and current row)",
        "moneda",
    ),
    "merchant_volume_rank": (
        "merchant_performance",
        "dense_rank() over(partition by currency order by sum(captured_volume) desc)",
        "posición",
    ),
    "period_end_active_merchants": ("payment_activity", "count(distinct merchant_id)", "comercios"),
    "merchant_monthly_volume_lod": ("merchant_performance", "sum(captured_volume)", "moneda"),
    "average_merchant_daily_volume_lod": ("merchant_performance", "avg(captured_volume)", "moneda"),
    "currency_period_volume_lod": ("merchant_performance", "sum(captured_volume)", "moneda"),
}
GRAINS = {
    "daily_captured_volume_running_total": ("currency", "business_date"),
    "captured_volume_rolling_7d": ("currency", "business_date"),
    "merchant_volume_rank": ("currency", "merchant_id"),
    "period_end_active_merchants": ("currency",),
    "merchant_monthly_volume_lod": ("currency", "merchant_id", "month"),
    "average_merchant_daily_volume_lod": ("currency",),
    "currency_period_volume_lod": ("currency",),
}
RISK_PREDICTIVE_GRAIN = (
    "model_version",
    "inference_channel",
    "horizon_days",
    "cohort_date",
    "cohort_end",
)
RISK_PREDICTIVE = {
    "credit_exposure_weighted_pd": (
        "credit_risk_metrics",
        "max(weighted_probability)",
        "proporción",
    ),
    "credit_expected_loss": ("credit_risk_metrics", "sum(expected_loss)", "moneda sintética"),
    "confirmed_fraud_amount_detected": (
        "fraud_risk_metrics",
        "sum(fraud_amount_detected)",
        "moneda sintética",
    ),
    "confirmed_fraud_amount_missed": (
        "fraud_risk_metrics",
        "sum(fraud_amount_missed)",
        "moneda sintética",
    ),
    "fraud_false_positive_rate": ("fraud_risk_metrics", "max(fpr)", "proporción"),
    "merchant_expected_loss": ("merchant_risk_metrics", "sum(expected_loss)", "moneda sintética"),
}
RISK_OBSERVED = {
    "credit_observed_default_rate": (
        "credit_risk_metrics",
        "sum(adverse_outcomes)/nullif(sum(mature_observations),0)",
        "proporción",
    ),
    "merchant_cohort_exposure": ("merchant_risk_metrics", "sum(exposure)", "moneda sintética"),
    "merchant_cohort_exposure_at_risk": (
        "merchant_risk_metrics",
        "sum(exposure_at_risk)",
        "moneda sintética",
    ),
}
RISK_GRAINS = {
    **dict.fromkeys(RISK_PREDICTIVE, RISK_PREDICTIVE_GRAIN),
    "credit_observed_default_rate": ("horizon_days", "cohort_date"),
    "merchant_cohort_exposure": ("merchant_category", "horizon_days", "cohort_date"),
    "merchant_cohort_exposure_at_risk": ("merchant_category", "horizon_days", "cohort_date"),
}
ALL_METRICS = {**METRICS, **RISK_PREDICTIVE, **RISK_OBSERVED}


@dataclass(frozen=True)
class Intent:
    metric: str
    start: date
    end: date
    release: str
    dimensions: tuple[str, ...] = ("currency",)
    currency: str | None = None
    limit: int = 1000


def list_metrics():
    return {k: {"view": v[0], "unit": v[2]} for k, v in ALL_METRICS.items()}


def default_grain(metric):
    return GRAINS.get(metric) or RISK_GRAINS.get(metric) or ("currency",)


def list_dimensions(metric):
    if metric not in ALL_METRICS:
        raise ValueError("UNKNOWN_METRIC")
    if metric in GRAINS or metric in RISK_GRAINS:
        return default_grain(metric)
    return tuple(
        k
        for k in VIEWS[METRICS[metric][0]][1]
        if k
        in ("currency", "business_date", "merchant_id", "merchant_category", "capture_cohort_date")
    )


def validate(intent, principal):
    if principal != "semantic_reader":
        raise PermissionError("ACCESS_DENIED")
    if (
        type(intent) is not Intent
        or type(intent.start) is not date
        or type(intent.end) is not date
        or type(intent.limit) is not int
        or type(intent.dimensions) is not tuple
        or type(intent.metric) is not str
        or not all(type(k) is str for k in intent.dimensions)
    ):
        raise ValueError("INVALID_PARAMETER")
    if not intent.release:
        raise ValueError("STALE_RELEASE")
    if intent.metric.casefold() in ("ventas", "sales"):
        raise ValueError("AMBIGUOUS_TERM")
    allowed = list_dimensions(intent.metric)
    if not 1 <= intent.limit <= 1000 or not 1 <= (intent.end - intent.start).days <= 366:
        raise ValueError("QUERY_BUDGET_EXCEEDED")
    if intent.currency not in ("PEN", "USD", None):
        raise ValueError("INVALID_PARAMETER")
    risk = intent.metric in RISK_GRAINS
    if risk and intent.currency is not None:
        raise ValueError("INVALID_PARAMETER")
    if not risk and not intent.currency and "currency" not in intent.dimensions:
        raise ValueError("AMBIGUOUS_CURRENCY")
    if set(intent.dimensions) - set(allowed) or len(set(intent.dimensions)) != len(
        intent.dimensions
    ):
        raise ValueError("UNSUPPORTED_DIMENSION")
    if (intent.metric in GRAINS or risk) and intent.dimensions != allowed:
        raise ValueError("UNSUPPORTED_GRAIN")
    return ALL_METRICS[intent.metric]


def compile(intent, principal):
    view, expr, _ = validate(intent, principal)
    fields = ["date_trunc('month',business_date)" if k == "month" else k for k in intent.dimensions]
    day = {
        "dispute_metrics": "capture_cohort_date",
        **dict.fromkeys(RISK_VIEWS, "cohort_date"),
    }.get(view, "business_date")
    start = (
        intent.end - timedelta(days=1)
        if intent.metric == "period_end_active_merchants"
        else intent.start
    )
    args = [start, intent.end]
    filters = [day + ">=$1", day + "<$2"]
    if intent.currency:
        args.append(intent.currency)
        filters.append("currency=$3")
    if view == "payment_activity":
        filters.append("payment_status='CAPTURED'")
    if intent.metric in RISK_GRAINS:
        filters.append(
            "model_version IS NOT NULL"
            if intent.metric in RISK_PREDICTIVE
            else "model_version IS NULL"
        )
    sql = (
        "SELECT "
        + ",".join([*fields, expr + " AS value"])
        + " FROM semantic."
        + view
        + " WHERE "
        + " AND ".join(filters)
    )
    if fields:
        sql += (
            " GROUP BY "
            + ",".join(fields)
            + " ORDER BY "
            + ("sum(captured_volume) DESC," if intent.metric == "merchant_volume_rank" else "")
            + ",".join(fields)
        )
    sql += f" LIMIT {intent.limit}"
    check(sql)
    return sql, args


def describe_model(db):
    row = db.execute(
        "SELECT semantic_release_id,manifest_sha256,body FROM semantic.release_context"
    ).fetchone()
    if (
        not row
        or digest(row[2]).hex() != row[1]
        or row[2]["semantic_release_id"] != row[0]
        or row[2]["model_version"] != MODEL_VERSION
        or row[2]["contract_sha256"] != digest(VIEWS).hex()
    ):
        raise ValueError("STALE_RELEASE")
    return row[2]


def explain(intent, principal):
    sql, args = compile(intent, principal)
    return dict(sql=sql, parameters=[type(v).__name__ for v in args], grain=intent.dimensions)


def execute(db, intent, principal):
    import psycopg

    sql, args = compile(intent, principal)
    with db.transaction():
        db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        db.execute("SET LOCAL statement_timeout='5s'")
        db.execute("SET LOCAL lock_timeout='2s'")
        db.execute("SET LOCAL search_path=pg_catalog")
        db.execute(
            "SELECT pg_advisory_xact_lock_shared(hashtextextended('edep.semantic.release',0))"
        )
        if db.execute("SELECT current_user").fetchone()[0] != principal:
            raise PermissionError("ACCESS_DENIED")
        context = describe_model(db)
        if context["semantic_release_id"] != intent.release:
            raise ValueError("STALE_RELEASE")
        if intent.metric in RISK_GRAINS:
            frozen = context["snapshot_ids"]
            selected = {
                name: spec for name, spec in views_for(frozen).items() if name in RISK_VIEWS
            }
            if (
                ALL_METRICS[intent.metric][0] not in selected
                or (intent.metric in RISK_PREDICTIVE and "mart_risk_model_metrics" not in frozen)
                or context.get("risk_contract_sha256") != digest(selected).hex()
            ):
                raise ValueError("INCOMPLETE_COVERAGE")
        if intent.metric in (
            "captured_volume_rolling_7d",
            "period_end_active_merchants",
            "daily_captured_volume_running_total",
        ):
            complete = db.execute(
                """SELECT count(*) FROM semantic.daily_payment_metrics WHERE business_date>=%s AND business_date<%s
            AND (currency=%s OR %s::text IS NULL)""",
                (*args[:2], intent.currency, intent.currency),
            ).fetchone()[0]
            if complete != (args[1] - args[0]).days * (1 if intent.currency else 2):
                raise ValueError("INCOMPLETE_COVERAGE")
        with psycopg.RawCursor(db) as cur:
            rows = cur.execute(sql, args).fetchall()
        warnings = (
            ["Primeras seis fechas con ventana parcial"]
            if intent.metric == "captured_volume_rolling_7d"
            else []
        )
        if intent.metric == "chargeback_rate":
            warnings.append("Madurez de cohorte sin evaluar")
        return dict(
            **context,
            query_id=str(uuid4()),
            metrics={intent.metric: list_metrics()[intent.metric]},
            dimensions=intent.dimensions,
            grain=intent.dimensions,
            rows=rows,
            row_count=len(rows),
            warnings=warnings,
            fingerprint=digest([sql, list(map(str, args))]).hex(),
        )
