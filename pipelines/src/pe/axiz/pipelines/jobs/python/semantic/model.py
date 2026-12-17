"""Contrato público de pagos. Cada columna especifica el origen y el tipo SQL."""

MODEL_VERSION = "1.0.0"
VIEWS = {
    "payment_activity": [
        "fct_payments",
        {
            "transaction_id": ["transaction_id", "text"],
            "business_date": ["business_date", "date"],
            "merchant_id": ["merchant_id", "text"],
            "merchant_category": ["merchant_category", "text"],
            "currency": ["currency", "text"],
            "captured_amount": ["amount", "numeric(24,2)"],
            "payment_status": ["status", "text"],
        },
    ],
    "authorization_activity": [
        "fct_authorizations",
        {
            "authorization_id": ["authorization_id", "text"],
            "business_date": ["business_date", "date"],
            "merchant_id": ["merchant_id", "text"],
            "currency": ["currency", "text"],
            "amount": ["amount", "numeric(24,2)"],
            "eligible_flag": ["eligible_flag", "boolean"],
            "approved_flag": ["approved_flag", "boolean"],
        },
    ],
    "daily_payment_metrics": [
        "mart_daily_payment_metrics",
        {
            "business_date": ["business_date", "date"],
            "currency": ["currency", "text"],
            "captured_count": ["captures", "bigint"],
            "captured_volume": ["captured_amount", "numeric(24,2)"],
            "eligible_authorizations": ["authorizations", "bigint"],
            "approved_authorizations": ["approved", "bigint"],
            "approval_rate": ["authorization_approval_rate", "numeric(24,8)"],
            "average_ticket": ["average_ticket", "numeric(24,8)"],
        },
    ],
    "merchant_performance": [
        "mart_merchant_metrics",
        {
            "business_date": ["business_date", "date"],
            "merchant_id": ["merchant_id", "text"],
            "currency": ["currency", "text"],
            "captured_count": ["captures", "bigint"],
            "captured_volume": ["captured_amount", "numeric(24,2)"],
            "fees": ["fees", "numeric(24,2)"],
            "net_settlement": ["net", "numeric(24,2)"],
            "average_ticket": ["average_ticket", "numeric(24,8)"],
        },
    ],
    "settlement_reconciliation": [
        "mart_reconciliation",
        {
            "business_date": ["business_date", "date"],
            "merchant_id": ["merchant_id", "text"],
            "currency": ["currency", "text"],
            "expected_amount": ["expected_net", "numeric(24,2)"],
            "settled_amount": ["reported_net", "numeric(24,2)"],
            "explained_difference": ["explained", "numeric(24,2)"],
            "reconciliation_gap": ["unexplained", "numeric(24,2)"],
            "status": ["status", "text"],
        },
    ],
    "dispute_metrics": [
        "mart_risk_disputes",
        {
            "capture_cohort_date": ["business_date", "date"],
            "merchant_id": ["merchant_id", "text"],
            "currency": ["currency", "text"],
            "cohort_captured_count": ["captures", "bigint"],
            "final_chargeback_count": ["losses", "bigint"],
            "disputed_amount": ["disputed", "numeric(24,2)"],
            "chargeback_rate": ["chargeback_rate", "numeric(24,8)"],
            "cohort_maturity": ["cohort_maturity", "text"],
        },
    ],
    "merchant_directory": [
        "dim_merchant",
        {
            "merchant_id": ["merchant_id", "text"],
            "merchant_label": ["name_synthetic", "text"],
            "merchant_category": ["mcc", "text"],
            "status": ["status", "text"],
        },
    ],
}

RISK_VIEWS = {
    family + "_risk_metrics": [
        f"mart_{family}_risk_history",
        {
            "cohort_date": ["cohort_date", "date"],
            "as_of": ["as_of", "date"],
            "horizon_days": ["horizon_days", "integer"],
            "observations": ["observations", "bigint"],
            "mature_observations": ["mature_observations", "bigint"],
            "adverse_outcomes": ["adverse_outcomes", "bigint"],
            "observed_adverse_rate": ["adverse_outcomes mature_observations", "numeric(24,8)"],
            "exposure": ["exposure", "numeric(24,2)"],
            "exposure_at_risk": ["exposure_at_risk", "numeric(24,2)"],
            "cohort_end": ["cohort_date", "date"],
            "model_version": ["", "text"],
            "inference_channel": ["", "text"],
            "evaluation_revision": ["", "bigint"],
            "label_release_id": ["", "text"],
            "state": ["", "text"],
            "weighted_probability": ["", "numeric(24,8)"],
            "synthetic_lgd": ["", "numeric(24,8)"],
            "expected_loss": ["", "numeric(24,2)"],
            "fraud_amount_detected": ["", "numeric(24,2)"],
            "fraud_amount_missed": ["", "numeric(24,2)"],
            "fpr": ["", "numeric(24,8)"],
        },
    ]
    for family in ("credit", "fraud", "merchant")
}
RISK_VIEWS["merchant_risk_metrics"][1]["merchant_category"] = ["merchant_category", "text"]


def views_for(snapshots):
    return {**VIEWS, **{name: spec for name, spec in RISK_VIEWS.items() if spec[0] in snapshots}}
