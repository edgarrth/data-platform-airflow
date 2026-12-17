"""Asociaciones por activo y columna. Nunca se leen valores ni muestras de filas."""

import re

from .fields import COLUMNS, FACTS, OUTCOME_TABLES, RISK_EVALUATION_MART, RISK_MARTS, SILVER
from .ownership import assignment, ownership_changes, verify_assignment
from .vocabulary import CLASSIFICATIONS, GLOSSARY, TERMS

TABLE_TERMS = {
    "customer_history": "Cliente",
    "merchant_history": "Comercio",
    "entity_key_map": "Correspondencia",
    "customers": "Cliente",
    "profiles": "Cliente",
    "cards": "Tarjeta",
    "merchants": "Comercio",
    "terminals": "Terminal",
    "authorizations": "Autorizacion",
    "payments": "Pago",
    "settlements": "Liquidacion",
    "disputes": "Disputa",
    "fx_rates": "TipoCambio",
    "dim_date": "FechaNegocio",
    "dim_currency": "Moneda",
    "dim_customer": "Cliente",
    "dim_merchant": "Comercio",
    "fct_authorizations": "Autorizacion",
    "fct_payments": "Pago",
    "fct_settlements": "Liquidacion",
    "fct_disputes": "Disputa",
    "mart_daily_payment_metrics": "Captura",
    "mart_merchant_metrics": "Comercio",
    "mart_reconciliation": "Conciliacion",
    "mart_risk_disputes": "Disputa",
    "fct_credit_exposure": "CuentaCredito",
    "fct_fraud_outcome": "ResultadoFraude",
    "fct_merchant_obligation": "ResultadoComercio",
    "authorization_activity": "Autorizacion",
    "payment_activity": "Pago",
    "daily_payment_metrics": "Captura",
    "merchant_performance": "Comercio",
    "settlement_reconciliation": "Conciliacion",
    "dispute_metrics": "Disputa",
    "merchant_directory": "Comercio",
    RISK_EVALUATION_MART: "RendimientoModelo",
}
TABLE_TERMS.update({SILVER[k]: TABLE_TERMS[v] for k, v in FACTS.items()})
for family, name in FACTS.items():
    terms = (*OUTCOME_TABLES.get(family, ()), RISK_MARTS[family], family + "_risk_metrics")
    TABLE_TERMS.update(dict.fromkeys(terms, TABLE_TERMS[name]))
RISK = (
    set(SILVER.values())
    | set(FACTS.values())
    | {name for tables in OUTCOME_TABLES.values() for name in tables}
)
LAYERS = {
    "gold": "Gold",
    "silver": "Silver",
    "semantic_candidate": "Semantic",
    "semantic": "Semantic",
}
BY_TERM = {
    "Correspondencia": "mapping_id source_key canonical_key",
    "IngresoMensual": "monthly_income",
    "Cliente": "customer_id customer_ref segment",
    "Tarjeta": "card_id",
    "Comercio": "merchant_key merchant_id merchant_category mcc name_synthetic merchant_label",
    "Terminal": "terminal_id location_code",
    "Pago": "transaction_id payment_status",
    "Autorizacion": "authorization_id approved_at authorized_amount eligible_flag approved_flag authorizations approved eligible_authorizations approved_authorizations",
    "Captura": "captured captured_count captured_amount captured_volume captures cohort_captured_count",
    "ImporteBruto": "gross_amount",
    "Moneda": "currency target_currency",
    "FechaNegocio": "business_date capture_cohort_date",
    "TipoCambio": "rate",
    "Comision": "fee fee_id fees",
    "Ajuste": "included post included_adjustment_total post_adjustment_total adjustment_total explained explained_difference",
    "Liquidacion": "settlement_id",
    "NetoLiquidado": "net_amount net_current net_expected net net_settlement reported_net expected_net expected_amount settled_amount",
    "Conciliacion": "unexplained reconciliation_gap",
    "Disputa": "dispute_id disputes disputed disputed_amount reason",
    "Contracargo": "chargeback_rate losses loss_amount final_chargeback_count",
    "TasaAprobacion": "approval_rate authorization_approval_rate",
    "TicketPromedio": "average_ticket",
}
FIELDS = {field: term for term, names in BY_TERM.items() for field in names.split()}
IDENTIFIERS = {
    "source_key",
    "canonical_key",
    "customer_id",
    "customer_ref",
    "card_id",
    "entity_id",
    "beneficiary_account_ciphertext",
    "beneficiary_account_masked",
}
CDE = {
    "customer_id",
    "authorization_id",
    "transaction_id",
    "merchant_id",
    "transaction_amount",
    "currency",
    "net_settlement_amount",
    "monthly_income",
    "default_flag",
    "fraud_confirmed",
}


def critical_element(table, name):
    if name in CDE:
        return name
    if (name == "amount" and table in {"payments", "fct_payments"}) or (
        name == "captured_amount" and table == "payment_activity"
    ):
        return "transaction_amount"
    if name == "net_amount" and table in {"settlements", "fct_settlements"}:
        return "net_settlement_amount"
    if name == "label":
        return {"fct_credit_exposure": "default_flag", "fct_fraud_outcome": "fraud_confirmed"}.get(
            table
        )
    return None


def concept(table, name):
    if table in {"fct_credit_exposure", "credit_account_history"} and name == "days_past_due":
        # P06 enlaza el resultado de credit_installments por source_id.
        return "Cuota"
    if name in {"status", "amount", "outcome_status", "label", "exposure"}:
        return TABLE_TERMS[table]
    return FIELDS.get(name)


def label(fqn):
    glossary = fqn.startswith(GLOSSARY + ".")
    if glossary and fqn.split(".")[1] not in TERMS:
        raise ValueError("Término desconocido " + fqn)
    return dict(
        tagFQN=fqn,
        source="Glossary" if glossary else "Classification",
        labelType="Automated",
        state="Suggested" if fqn.startswith("SyntheticPII.") else "Confirmed",
    )


def sensitivity(restricted):
    return (
        ["Sensitivity.Restricted", "EdepProteccion.Restringido"]
        if restricted
        else ["Sensitivity.Internal"]
    )


# Excepciones rechazadas por un revisor. Cada entrada debe citar su decisión de gobierno.
REJECTED_SUGGESTIONS: dict[tuple[str, str, str], str] = {}
STRONGER = {"Sensitivity.Internal": "Sensitivity.Restricted", "Tier.Tier2": "Tier.Tier1"}


def expected(layer, table, names):
    """La clave vacía identifica la tabla. Una columna sin término conserva su clasificación."""
    if set(names) - set(COLUMNS[table].split()) or len(set(names)) != len(names):
        raise ValueError("Revisar clasificación de campos nuevos o duplicados en " + table)
    result = {}
    restricted = table in RISK
    for name in names:
        private = (
            table in RISK
            or name in IDENTIFIERS
            or name in {"monthly_income", "default_flag", "fraud_confirmed"}
            or name.startswith(("crypto_", "beneficiary_account"))
        )
        restricted |= private
        tags = sensitivity(private)
        if name in IDENTIFIERS and not REJECTED_SUGGESTIONS.get((layer, table, name)):
            tags.append("SyntheticPII.Identifier")
        if critical_element(table, name):
            tags.append("CDE.Critical")
        term = concept(table, name)
        if term:
            tags.append(GLOSSARY + "." + term)
        if (table in {"payments", "fct_payments"} and name == "status") or (
            table == "payment_activity" and name == "payment_status"
        ):
            # REVERSED es un valor del estado. No representa una bandera independiente.
            tags.append(GLOSSARY + ".Reversion")
        result[name] = [label(key) for key in tags]
    tags = [
        "EdepProteccion.Sintetico",
        "Layer." + LAYERS[layer],
        "Purpose.Risk"
        if table in RISK
        or table in RISK_MARTS.values()
        or table.endswith("_risk_metrics")
        or table == RISK_EVALUATION_MART
        else "Purpose.Payments",
        "Tier.Tier1" if any(critical_element(table, n) for n in result) else "Tier.Tier2",
        GLOSSARY + "." + TABLE_TERMS[table],
        *sensitivity(restricted),
    ]
    if layer.startswith("semantic"):
        tags.append(
            "Lifecycle.Candidate" if layer == "semantic_candidate" else "Lifecycle.Published"
        )
    result[""] = [label(key) for key in tags]
    return result


def direct(tags):
    return [t for t in tags if t.get("labelType") not in {"Derived", "Propagated"}]


def merge(current, required):
    """No rebajar clasificaciones ni reemplazar decisiones de un revisor."""
    tags = {t["tagFQN"]: t for t in direct(current)}
    for tag in required:
        fqn = tag["tagFQN"]
        if fqn in tags or (
            STRONGER.get(fqn) in tags and tags[STRONGER[fqn]]["state"] == "Confirmed"
        ):
            continue
        weaker = next(
            (key for key, strong in STRONGER.items() if strong == fqn and key in tags), None
        )
        if weaker and tags[weaker]["labelType"] == "Automated":
            del tags[weaker]
        group = fqn.split(".")[0]
        if group in {"Tier", "Lifecycle", "Layer", "Sensitivity"} and any(
            k.startswith(group + ".") for k in tags
        ):
            raise ValueError("Conflicto de clasificación en " + group)
        if fqn == "Sensitivity.Internal" and (
            "EdepProteccion.Restringido" in tags or "PII.Sensitive" in tags
        ):
            raise ValueError("No se puede rebajar una restricción")
        tags[fqn] = tag
    return list(tags.values())


def targets(item):
    return {"": item, **{col["name"]: col for col in item["columns"]}}


def missing_labels(item, required):
    missing = []
    actual = targets(item)
    for name, tags in required.items():
        if name not in actual:
            missing.append((name, "columna ausente"))
            continue
        found = {
            (t["source"], t["tagFQN"]): t["state"] for t in direct(actual[name].get("tags", []))
        }
        wanted = {t["tagFQN"] for t in tags}
        accepted = wanted | {STRONGER[k] for k in wanted if k in STRONGER}
        for assigned in direct(actual[name].get("tags", [])):
            key = assigned["tagFQN"]
            if (
                assigned.get("labelType") == "Automated"
                and key.split(".")[0] in {*CLASSIFICATIONS, GLOSSARY, "Tier"}
                and key not in accepted
                and not (
                    key == "EdepProteccion.Restringido"
                    and ("Classification", "Sensitivity.Restricted") in found
                )
            ):
                missing.append((name, "etiqueta inesperada " + key))
        for tag in tags:
            state = found.get((tag["source"], tag["tagFQN"]))
            stronger = STRONGER.get(tag["tagFQN"])
            if stronger and found.get(("Classification", stronger)) == "Confirmed":
                continue
            if state not in {"Confirmed", tag["state"]}:
                missing.append((name, tag["tagFQN"]))
    return missing


def verify_table(item):
    if not item.get("columns") or item.get("deleted"):
        raise ValueError("Ficha sin columnas o eliminada")
    verify_assignment(item)
    layer, table = item["fullyQualifiedName"].split(".")[-2:]
    required = expected(layer, table, [c["name"] for c in item["columns"]])
    missing = missing_labels(item, required)
    if missing:
        raise ValueError(f"Etiquetas incompletas en {layer}.{table} {missing[:3]}")


def additions(item, required):
    """Parche aditivo respecto de la misma versión, sin reescribir contratos ni vistas."""
    ops = []
    for index, (name, entity) in enumerate(targets(item).items(), start=-1):
        prefix = f"/columns/{index}" if name else ""
        existing = direct(entity.get("tags", []))
        combined = merge(existing, required[name])
        if existing != combined:
            if name:
                ops.append(dict(op="test", path=prefix + "/name", value=name))
            ops.append(dict(op="add", path=prefix + "/tags", value=combined))
    if ops:
        ops.insert(0, dict(op="test", path="/version", value=item["version"]))
    return ops


def reconcile_tags(client, item, required, description=None):
    ops = additions(item, required)
    changes = ownership_changes(client, item)
    if description and description != item.get("description"):
        current = item.get("description", "")
        if current and not any(re.fullmatch(pattern, current) for pattern in MANAGED_DESCRIPTIONS):
            raise ValueError("Revisar descripción manual en " + item["fullyQualifiedName"])
        # OM exige EditAll para comparar /version. En el refresco normal sólo
        # cambia la descripción. Proteger ese valor en la misma operación JSON Patch.
        if not ops and not changes and "description" in item:
            ops.append(dict(op="test", path="/description", value=item["description"]))
        changes.append(dict(op="add", path="/description", value=description))
    if not ops and not changes:
        return False
    if not ops:
        ops.append(dict(op="test", path="/version", value=item["version"]))
    client.patch("tables", item["id"], ops + changes)
    return True


MANAGED_DESCRIPTIONS = (
    r"Tabla (silver|gold) de pagos sintéticos\. Snapshot Iceberg [0-9]+\.",
    r"Historia sintética de riesgo\. Snapshot [0-9]+\. Filas [0-9]+\. Sólo para evaluación en laboratorio\.",
    r"Vista de pagos sintéticos\. Origen Gold [a-z_]+\. Versión semántica [0-9a-f-]+\. Los importes requieren moneda\. Recalcular tasas sobre sus componentes\.",
)


def schema_signature(item):
    keys = ("name", "dataType", "dataTypeDisplay", "precision", "scale")
    return [tuple(c.get(k) for k in keys) for c in item["columns"]]


def publish(client, **body):
    fqn = body["databaseSchema"] + "." + body["name"]
    layer = body["databaseSchema"].split(".")[-1]
    fields = "columns,owners,domains,tags,dataProducts"
    previous = client.entity("tables", fqn, missing=True, fields=fields)
    required = expected(layer, body["name"], [c["name"] for c in body["columns"]])
    if previous:
        if (
            previous["fullyQualifiedName"] != fqn
            or previous.get("deleted")
            or previous["tableType"] != body["tableType"]
            or schema_signature(previous) != schema_signature(body)
        ):
            raise ValueError("Revisar cambio de esquema en " + fqn)
        identity = previous["id"]
        reconcile_tags(client, previous, required, body["description"])
    else:
        body.update(assignment(client, body["name"], {}))
        for name, entity in targets(body).items():
            entity["tags"] = required[name]
        identity = client.call("POST", "tables", body)["id"]
    item = client.entity("tables", fqn, fields=fields)
    if (
        item["id"] != identity
        or item.get("deleted")
        or item["fullyQualifiedName"] != fqn
        or schema_signature(item) != schema_signature(body)
        or item.get("description") != body["description"]
        or missing_labels(item, required)
    ):
        raise ValueError("Publicación de metadatos incompleta en " + fqn)
    verify_assignment(item)
    return item


def verify_contract(item, contract):
    if not contract or contract.get("entity", {}).get("id") != item["id"]:
        raise ValueError("Contrato ausente o de otra entidad")
    if schema_signature(item) != schema_signature({"columns": contract.get("schema") or []}):
        raise ValueError("Esquema de contrato divergente, revisar versión")
