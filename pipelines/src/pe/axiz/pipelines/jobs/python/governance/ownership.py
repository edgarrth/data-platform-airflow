"""Responsabilidad del laboratorio. Los equipos se crean sin miembros ni cambios de permisos."""

TEAMS = {
    "payments_data": "Datos de autorizaciones y pagos",
    "merchant_data": "Datos de comercios y terminales",
    "finance_data": "Liquidaciones y conciliación financiera",
    "data_governance": "Gobierno transversal, referencias y calidad",
}
# PagosEDEP conserva la identidad de Payments. No se publica una segunda copia.
DOMAINS = {
    "PagosEDEP": ("payments_data", "Pagos, liquidaciones y disputas sintéticas"),
    "Merchants": ("merchant_data", "Comercios y terminales de aceptación."),
    "Settlement": ("finance_data", "Liquidación y conciliación de pagos."),
    "ReferenceData": ("data_governance", "Datos de referencia y dimensiones compartidas."),
    "Risk": ("data_governance", "Riesgos de la cartera sintética."),
    "Risk.Disputes": ("finance_data", "Disputas y contracargos."),
    "Risk.FraudRisk": ("payments_data", "Resultados observados de fraude."),
    "Risk.MerchantRisk": ("merchant_data", "Seguimiento de obligaciones de comercios."),
    "Risk.CreditRisk": ("finance_data", "Exposición e incumplimiento crediticio."),
}
PRODUCTS = {
    "RiskModelPerformance": ("Risk", "Indicadores de cohortes evaluadas por versión y canal."),
    "PaymentReferenceData": (
        "ReferenceData",
        "Calendario, monedas y tipos de cambio del laboratorio.",
    ),
    "DisputeAnalytics": ("Risk.Disputes", "Análisis de disputas y contracargos por cohorte."),
    "FraudOutcomes": ("Risk.FraudRisk", "Histórico de resultados de fraude por corte."),
    "MerchantObligations": ("Risk.MerchantRisk", "Histórico de obligaciones de comercios."),
    "CreditExposure": ("Risk.CreditRisk", "Histórico de exposición y desempeño crediticio."),
    "EdepPagos": ("PagosEDEP", "Datos conformados de pagos y liquidaciones"),
    "PaymentAnalytics": ("PagosEDEP", "Análisis de autorizaciones y capturas por fecha y moneda."),
    "MerchantPerformance": (
        "Merchants",
        "Actividad, importes y evolución de disputas por comercio.",
    ),
    "FinancialReconciliation": (
        "Settlement",
        "Contraste de importes netos y diferencias en la conciliación.",
    ),
}
ASSETS = {
    "Risk": "mart_risk_model_metrics",
    "PagosEDEP": "customer_history customers profiles cards payments authorizations fct_payments fct_authorizations dim_customer mart_daily_payment_metrics daily_payment_metrics payment_activity authorization_activity",
    "Merchants": "merchant_history merchants terminals dim_merchant mart_merchant_metrics merchant_performance merchant_directory",
    "Settlement": "settlements fct_settlements mart_reconciliation settlement_reconciliation",
    "ReferenceData": "dim_date dim_currency fx_rates entity_key_map",
    "Risk.Disputes": "disputes fct_disputes mart_risk_disputes dispute_metrics",
    "Risk.FraudRisk": "fraud_case_history fct_fraud_outcome mart_fraud_risk_history fraud_risk_metrics",
    "Risk.MerchantRisk": "merchant_obligation_history merchant_loss_history fct_merchant_obligation fct_merchant_loss mart_merchant_risk_history merchant_risk_metrics",
    "Risk.CreditRisk": "credit_account_history credit_installment_history fct_credit_exposure fct_credit_repayment mart_credit_risk_history credit_risk_metrics",
}
DOMAIN_BY_TABLE = {name: domain for domain, names in ASSETS.items() for name in names.split()}


def ensure_organization(admin):
    teams = {}
    for name, description in TEAMS.items():
        team = admin.entity("teams", name, missing=True)
        if not team:
            team = admin.put(
                "teams", name=name, teamType="Group", description=description, isJoinable=False
            )
        if team["teamType"] != "Group" or team.get("isJoinable"):
            raise ValueError("Revisar equipo existente " + name)
        teams[name] = dict(type="team", id=team["id"])
    for fqn, (team, description) in DOMAINS.items():
        parent, _, name = fqn.rpartition(".")
        spec = dict(name=name, domainType="Source-aligned", description=description)
        if parent:
            spec["parent"] = parent
        ensure_owner(admin, "domains", fqn, spec, teams[team])
    for name, (domain, description) in PRODUCTS.items():
        spec = dict(name=name, domains=[domain], description=description)
        ensure_owner(admin, "dataProducts", name, spec, teams[DOMAINS[domain][0]])
    verify_organization(admin)


def ensure_owner(admin, path, fqn, spec, owner):
    current = admin.entity(path, fqn, fields="owners", missing=True)
    if not current:
        admin.put(path, owners=[owner], **spec)
    elif (
        not current.get("owners")
        or all(r.get("inherited") and r["id"] == owner["id"] for r in current["owners"])
    ) and current.get("description") == spec["description"]:
        admin.patch(
            path,
            current["id"],
            [
                dict(op="test", path="/version", value=current["version"]),
                dict(op="add", path="/owners", value=[owner]),
            ],
        )


def verify_organization(client):
    for path, items in (("domains", DOMAINS), ("dataProducts", PRODUCTS)):
        for fqn, (key, _) in items.items():
            product = path == "dataProducts"
            doc = client.entity(path, fqn, fields="owners,domains" if product else "owners")
            owner = DOMAINS[key][0] if product else key
            if (
                doc["fullyQualifiedName"] != fqn
                or doc.get("deleted")
                or {
                    (x["type"], x["name"])
                    for x in doc.get("owners", [])
                    if not x.get("inherited") and not x.get("deleted")
                }
                != {("team", owner)}
                or (product and key not in fqns(doc, "domains"))
            ):
                raise ValueError("Dominio o producto divergente " + fqn)


def fqns(item, field):
    return {
        ref["fullyQualifiedName"]
        for ref in item.get(field, [])
        if not ref.get("inherited") and not ref.get("deleted")
    }


def product_names(table):
    domain = DOMAIN_BY_TABLE[table]
    if domain == "PagosEDEP":
        return (
            {"PaymentAnalytics"}
            if table.startswith(("fct_", "mart_"))
            or table in {"daily_payment_metrics", "payment_activity", "authorization_activity"}
            else {"EdepPagos"}
        )
    return {p for p, (target, _) in PRODUCTS.items() if domain == target}


def team_name(table):
    return DOMAINS[DOMAIN_BY_TABLE[table]][0]


def verify_assignment(item):
    table = item["name"]
    if (
        {
            (x["type"], x["name"])
            for x in item.get("owners", [])
            if not x.get("inherited") and not x.get("deleted")
        }
        != {("team", team_name(table))}
        or DOMAIN_BY_TABLE[table] not in fqns(item, "domains")
        or not product_names(table) <= fqns(item, "dataProducts")
    ):
        raise ValueError("Falta asignación de negocio en " + item["fullyQualifiedName"])


def assignment(client, table, previous):
    """Migrar únicamente el propietario técnico conocido. Preservar vínculos adicionales."""
    owners = {(r["type"], r["name"]) for r in previous.get("owners", []) if not r.get("inherited")}
    name = team_name(table)
    if owners and owners not in ({("user", "edep_publisher")}, {("team", name)}):
        raise ValueError("Revisar propietario preexistente " + table)
    if fqns(previous, "domains") - {"PagosEDEP", DOMAIN_BY_TABLE[table]}:
        raise ValueError("Revisar dominio preexistente " + table)
    team = client.entity("teams", name)
    return dict(
        owners=[dict(type="team", id=team["id"])],
        domains=[DOMAIN_BY_TABLE[table]],
        dataProducts=sorted(
            (fqns(previous, "dataProducts") - {"EdepPagos"}) | product_names(table)
        ),
    )


def ownership_changes(client, item):
    """Aplicar los mismos vínculos a tablas anteriores sin recrear su esquema."""
    wanted = assignment(client, item["name"], item)
    changes = []
    for prop, names in wanted.items():
        if prop == "owners":
            if {r["id"] for r in item.get(prop, [])} == {names[0]["id"]}:
                continue
            refs = names
        else:
            if fqns(item, prop) == set(names):
                continue
            kind = "domain" if prop == "domains" else "dataProduct"
            refs = [dict(id=client.entity(prop, key)["id"], type=kind) for key in names]
        changes.append(dict(op="add", path="/" + prop, value=refs))
    return changes
