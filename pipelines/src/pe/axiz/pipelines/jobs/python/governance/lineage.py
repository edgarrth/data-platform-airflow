"""Correspondencias lógicas de facts.py, settlements_silver.py, gold.py y vistas V0006."""

from ..semantic.model import RISK_VIEWS, VIEWS
from .fields import RISK_EDGES, RISK_EVALUATION_MART, RISK_MART_EDGES


def same(names):
    return {key: key for key in names.split()}


# Cada clave es (origen, destino). El valor asocia salida con sus entradas reales.
# Las proyecciones SELECT * se resuelven sólo para los cuatro hechos que las usan.
GRAIN = same("business_date merchant_id currency")
DAILY = same("business_date currency")
MAPPINGS = {
    ("silver.customer_history", "silver.customers"): same(
        "customer_id segment country source_version updated_at deleted valid_from valid_to is_current record_id"
    ),
    ("silver.merchant_history", "silver.merchants"): same(
        "merchant_id name_synthetic mcc status source_version updated_at deleted valid_from valid_to is_current record_id"
    ),
    ("silver.profiles", "silver.entity_key_map"): {
        "source_key": "business_id",
        "canonical_key": "customer_ref",
        "mapping_id": "business_id",
    },
    ("silver.terminals", "silver.entity_key_map"): {
        "source_key": "terminal_id",
        "canonical_key": "merchant_id",
        "mapping_id": "terminal_id valid_from",
        **same("valid_from valid_to"),
    },
    ("silver.customer_history", "silver.entity_key_map"): {
        "source_key": "customer_id",
        "canonical_key": "customer_id",
        "mapping_id": "customer_id valid_from",
        **same("valid_from valid_to"),
    },
    ("silver.merchant_history", "silver.entity_key_map"): {
        "source_key": "merchant_id",
        "canonical_key": "merchant_id",
        "mapping_id": "merchant_id valid_from",
        **same("valid_from valid_to"),
    },
    ("silver.cards", "silver.authorizations"): same("card_id customer_id"),
    ("silver.merchants", "silver.authorizations"): same("merchant_id"),
    ("silver.authorizations", "silver.payments"): {
        **same("authorization_id card_id merchant_id currency customer_id"),
        "authorized_amount": "amount",
        "approved_at": "occurred_at",
    },
    ("silver.payments", "silver.settlements"): same("transaction_id merchant_id"),
    ("silver.payments", "silver.disputes"): {
        **same("transaction_id currency merchant_id"),
        "captured": "amount",
    },
    ("silver.payments", "gold.dim_date"): same("business_date"),
    ("silver.fx_rates", "gold.dim_currency"): same("currency target_currency"),
    ("silver.customers", "gold.dim_customer"): same("customer_id segment country"),
    ("silver.merchants", "gold.dim_merchant"): {
        **same("merchant_id name_synthetic mcc status valid_to is_current"),
        "merchant_key": "record_id",
        "valid_from": "valid_from",
    },
    ("silver.fx_rates", "silver.payments"): same("business_date currency"),
    ("silver.authorizations", "gold.fct_authorizations"): {"business_date": "occurred_at"},
    ("silver.payments", "gold.fct_payments"): {},
    ("gold.dim_merchant", "gold.fct_payments"): {
        "merchant_key": "merchant_key",
        "merchant_category": "mcc",
    },
    ("silver.settlements", "gold.fct_settlements"): {
        "included_adjustment_total": "included",
        "post_adjustment_total": "post",
        "adjustment_total": "included post",
    },
    ("silver.disputes", "gold.fct_disputes"): {},
    ("silver.payments", "gold.fct_disputes"): same("business_date"),
    ("gold.fct_payments", "gold.mart_daily_payment_metrics"): {
        **DAILY,
        "captures": "status",
        "captured_amount": "status amount",
        "average_ticket": "amount status",
    },
    ("gold.fct_authorizations", "gold.mart_daily_payment_metrics"): {
        **DAILY,
        "authorizations": "authorization_id",
        "approved": "status",
        "authorization_approval_rate": "status authorization_id",
    },
    ("gold.fct_payments", "gold.mart_merchant_metrics"): {
        **GRAIN,
        "captures": "transaction_id status",
        "captured_amount": "amount status",
        "average_ticket": "amount status",
    },
    ("gold.fct_disputes", "gold.mart_merchant_metrics"): {"disputes": "dispute_id"},
    ("gold.fct_settlements", "gold.mart_merchant_metrics"): {"net": "net_current", "fees": "fee"},
    ("gold.fct_settlements", "gold.mart_reconciliation"): {
        **GRAIN,
        "expected_net": "net_expected",
        "reported_net": "net_amount",
        "explained": "post",
        "unexplained": "net_current net_expected post",
    },
    ("gold.mart_merchant_metrics", "gold.mart_risk_disputes"): {
        **GRAIN,
        **same("captures disputes"),
        "chargeback_rate": "captures",
    },
    ("gold.fct_disputes", "gold.mart_risk_disputes"): {
        "disputed": "amount",
        "losses": "status",
        "loss_amount": "amount status",
        "chargeback_rate": "status",
    },
}
EDGES = list(MAPPINGS)
PASSTHROUGH = {
    ("silver." + name, "gold.fct_" + name)
    for name in ("payments", "settlements", "authorizations", "disputes")
}
SEMANTIC_INPUTS = {
    ("payment_activity", "captured_amount"): "amount status",
    ("authorization_activity", "eligible_flag"): "status",
    ("authorization_activity", "approved_flag"): "status",
    ("settlement_reconciliation", "status"): "unexplained",
    # V0006 declara el literal UNASSESSED, no existe una columna Gold equivalente.
    ("dispute_metrics", "cohort_maturity"): "",
}


def mapping(src, dst, columns):
    if (src, dst) in RISK_MART_EDGES:
        merchant = dst == "gold.mart_merchant_risk_history"
        mappings = dict(
            source_id="t0 merchant_category" if merchant else "t0",
            cohort_date="t0",
            as_of="t0",
            horizon_days="family",
            observations="source_id",
            mature_observations="label label_available_at t0",
            adverse_outcomes="label label_available_at t0",
            exposure="exposure",
            exposure_at_risk="exposure label label_available_at t0",
        )
        if merchant:
            mappings["merchant_category"] = "merchant_category"
        return mappings
    if (src, dst) in RISK_EDGES:
        label = "outcome_status event_date t0"
        if dst != "gold.fct_fraud_outcome":
            label += " days_past_due"
        return {**{k: k for k in columns}, "label": label}
    if (src, dst) in MAPPINGS:
        copied = {key: key for key in columns} if (src, dst) in PASSTHROUGH else {}
        return {**copied, **MAPPINGS[src, dst]}
    schema, view = dst.split(".")
    views = {**VIEWS, **RISK_VIEWS}
    if (
        schema in {"semantic", "semantic_candidate"}
        and view in RISK_VIEWS
        and src == "gold." + RISK_EVALUATION_MART
    ):
        return {
            **same(
                "as_of horizon_days observations mature_observations adverse_outcomes observed_adverse_rate evaluation_revision label_release_id state weighted_probability synthetic_lgd expected_loss fraud_amount_detected fraud_amount_missed fpr"
            ),
            "cohort_date": "week_start",
            "cohort_end": "week_end",
            "model_version": "candidate_id",
            "inference_channel": "channel",
            "exposure": "scored_exposure",
        }
    if (
        schema not in {"semantic", "semantic_candidate"}
        or view not in views
        or src != "gold." + views[view][0]
    ):
        raise ValueError(f"Dependencia no declarada de {src} a {dst}")
    return {k: SEMANTIC_INPUTS.get((view, k), v[0]) for k, v in views[view][1].items()}


def references(entity):
    return {col["name"]: col["fullyQualifiedName"] for col in entity["columns"]}


def links(source, target):
    src, dst = (".".join(e["fullyQualifiedName"].split(".")[-2:]) for e in (source, target))
    inputs, outputs = references(source), references(target)
    spec = mapping(src, dst, inputs)
    try:
        return [
            dict(fromColumns=[inputs[key] for key in names.split()], toColumn=outputs[out])
            for out, names in spec.items()
            if names
        ]
    except KeyError as exc:
        raise ValueError(f"Columna inexistente en de {src} a {dst} {exc}") from exc


def pairs(columns):
    return {(src, col["toColumn"]) for col in columns for src in col["fromColumns"]}


def observed(graph, source, target):
    matches = [
        e
        for e in graph["upstreamEdges"]
        if e["fromEntity"] == source["id"] and e["toEntity"] == target["id"]
    ]
    if len(matches) != 1:
        return set()
    return pairs((matches[0].get("lineageDetails") or {}).get("columnsLineage", []))


def reconcile(client, source, target, *, write):
    columns = links(source, target)
    path = "lineage/table/" + target["id"]
    graph = client.get(path, upstreamDepth=1, downstreamDepth=0)
    wanted = pairs(columns)
    actual = observed(graph, source, target)
    existing = [
        e
        for e in graph["upstreamEdges"]
        if e["fromEntity"] == source["id"] and e["toEntity"] == target["id"]
    ]
    if write and wanted and not existing:
        client.put(
            "lineage",
            edge=dict(
                fromEntity=dict(type="table", id=source["id"]),
                toEntity=dict(type="table", id=target["id"]),
                lineageDetails=dict(columnsLineage=columns),
            ),
        )
        graph = client.get(path, upstreamDepth=1, downstreamDepth=0)
        actual = observed(graph, source, target)
    if not wanted or wanted != actual:
        raise ValueError(
            f"Linaje divergente de {source['fullyQualifiedName']} a {target['fullyQualifiedName']}. Faltan {sorted(wanted - actual)[:2]} sobran {sorted(actual - wanted)[:2]}"
        )
    return len(wanted)
