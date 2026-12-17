"""Regresiones de glosario, etiquetas, evidencias y linaje de columna."""

import re
from copy import deepcopy
from pathlib import Path
from unittest.mock import Mock

import pytest
from pe.axiz.pipelines.jobs.python.governance.bindings import (
    BY_TERM,
    FIELDS,
    REJECTED_SUGGESTIONS,
    TABLE_TERMS,
    additions,
    critical_element,
    expected,
    label,
    merge,
    publish,
    reconcile_tags,
    targets,
    verify_contract,
    verify_table,
)
from pe.axiz.pipelines.jobs.python.governance.fields import COLUMNS, RISK_EDGES
from pe.axiz.pipelines.jobs.python.governance.lineage import (
    EDGES,
    SEMANTIC_INPUTS,
    links,
    mapping,
    observed,
    pairs,
    reconcile,
)
from pe.axiz.pipelines.jobs.python.governance.ownership import (
    ASSETS,
    DOMAIN_BY_TABLE,
    DOMAINS,
    PRODUCTS,
    TEAMS,
    assignment,
    product_names,
    team_name,
    verify_assignment,
)
from pe.axiz.pipelines.jobs.python.governance.vocabulary import (
    TERMS,
    verify_vocabulary,
)
from pe.axiz.pipelines.jobs.python.semantic.model import VIEWS

from scripts import catalog_coverage
from scripts.catalog_coverage import inventory


def entity(fqn, *fields):
    return dict(
        id=fqn,
        name=fqn.split(".")[-1],
        fullyQualifiedName=fqn,
        version=0.2,
        tableType="Iceberg",
        description="test",
        columns=[dict(name=name, fullyQualifiedName=fqn + "." + name) for name in fields],
    )


def tagged():
    item = entity(
        "edep_lake.edep.silver.payments", "transaction_id", "customer_id", "status", "amount"
    )
    item.update(
        owners=[dict(id="payments", type="team", name="payments_data")],
        domains=[dict(fullyQualifiedName="PagosEDEP")],
        dataProducts=[dict(fullyQualifiedName="EdepPagos")],
    )
    wanted = expected("silver", "payments", list(targets(item))[1:])
    for name, target in targets(item).items():
        target["tags"] = wanted[name]
    return item


def test_inventory_identity_and_vocabulary():
    names = list(inventory())
    assert len(set(names)) == len(names) == 59
    assert "edep_lake.edep.silver.credit_installment_history" in names
    assert "edep_lake.edep.gold.fct_merchant_loss" in names
    assert "edep_pg.warehouse.semantic.credit_risk_metrics" in names
    assert set(TABLE_TERMS.values()) | set(BY_TERM) <= TERMS.keys()
    assert sum(len(names.split()) for names in BY_TERM.values()) == len(FIELDS)
    for key, term in TERMS.items():
        assert term.definition and term.synonym and key not in term.related
        assert set(term.related) <= TERMS.keys()
    assert len(EDGES) == len(set(EDGES)) == 30
    assert {k.split(".")[1] for pair in EDGES for k in pair} <= TABLE_TERMS.keys()


def test_inventory_checks_physical_sources_alongside_column_lineage(monkeypatch):
    monkeypatch.setattr(catalog_coverage, "EDGES", ())
    monkeypatch.setattr(catalog_coverage, "RISK_EDGES", ())
    monkeypatch.setattr(catalog_coverage, "RISK_MART_EDGES", ())
    monkeypatch.setattr(catalog_coverage, "VIEWS", {})
    monkeypatch.setattr(catalog_coverage, "RISK_VIEWS", {})
    monkeypatch.setattr(catalog_coverage, "TARGETS", {"settlements": ("settlements",)})
    name = "edep_lake.edep.silver.settlements"
    path = "edep_rustfs.bronze.payments.settlements"
    source, unknown, target = "container-id", "other-id", "table-id"
    client = Mock()
    client.entity.return_value = {"id": target}
    nodes = [
        dict(id=source, type="container", fullyQualifiedName=path),
        dict(id=unknown, type="container", fullyQualifiedName="other.inbound"),
    ]
    graph = dict(nodes=nodes, upstreamEdges=[dict(fromEntity=source, toEntity=target)])
    client.get.return_value = graph
    assert catalog_coverage.audit_lineage(client) == (
        [],
        [dict(target=name, verified=[path], missing=[])],
        {},
    )
    graph["upstreamEdges"] = [dict(fromEntity=unknown, toEntity=target)]
    assert catalog_coverage.audit_lineage(client) == (
        [],
        [dict(target=name, verified=[], missing=[path])],
        {name: [unknown]},
    )


def test_vocabulary_requires_actual_synonyms_and_relations():
    client = Mock()

    def lookup(_path, fqn, **_kw):
        term = TERMS[fqn.split(".")[-1]]
        return dict(
            fullyQualifiedName=fqn,
            description=term.definition,
            entityStatus="Approved",
            synonyms=[term.synonym],
            relatedTerms=[
                dict(term=dict(fullyQualifiedName="EdepFinanzas." + key)) for key in term.related
            ],
        )

    client.entity.side_effect = lookup
    verify_vocabulary(client)
    client.entity.side_effect = lambda *a, **kw: {**lookup(*a, **kw), "relatedTerms": []}
    with pytest.raises(ValueError, match="incompleto"):
        verify_vocabulary(client)


@pytest.mark.parametrize(
    ("table", "name", "element"),
    [
        ("payments", "amount", "transaction_amount"),
        ("authorizations", "amount", None),
        ("disputes", "amount", None),
        ("fct_fraud_outcome", "label", "fraud_confirmed"),
        ("fct_credit_exposure", "label", "default_flag"),
        ("fct_merchant_obligation", "label", None),
        ("mart_daily_payment_metrics", "captured_amount", None),
    ],
)
def test_critical_element_is_contextual(table, name, element):
    assert critical_element(table, name) == element


def test_derived_labels_do_not_substitute_direct_assignments():
    item = tagged()
    verify_table(item)
    for tag in targets(item)["transaction_id"]["tags"]:
        if tag["source"] == "Glossary":
            tag["labelType"] = "Derived"
    with pytest.raises(ValueError, match=r"EdepFinanzas\.Pago"):
        verify_table(item)


def test_review_is_preserved_and_privacy_cannot_be_downgraded():
    item = tagged()
    tags = targets(item)["customer_id"]["tags"]
    suggestion = next(t for t in tags if t["tagFQN"] == "SyntheticPII.Identifier")
    assert suggestion["state"] == "Suggested"
    approved = {**suggestion, "state": "Confirmed", "labelType": "Manual"}
    assert merge([approved], [suggestion]) == [approved]
    assert merge(tags, [label("Sensitivity.Internal")]) == tags
    with pytest.raises(ValueError, match="rebajar"):
        merge([label("PII.Sensitive")], [label("Sensitivity.Internal")])
    assert not any(
        t["tagFQN"].startswith("SyntheticPII.") for t in targets(item)["transaction_id"]["tags"]
    )


def test_business_concepts_do_not_create_columns():
    assert "EdepFinanzas.Reversion" in {x["tagFQN"] for x in targets(tagged())["status"]["tags"]}
    terms = expected("gold", "fct_credit_exposure", ["days_past_due", "source_id"])
    assert "EdepFinanzas.Cuota" in {x["tagFQN"] for x in terms["days_past_due"]}
    assert not any(t["source"] == "Glossary" for t in terms["source_id"])
    assert "monthly_income" not in terms


def test_additive_patch_checks_version_and_column_identity():
    item = tagged()
    desired = expected("silver", "payments", list(targets(item))[1:])
    assert not additions(item, desired)
    targets(item)["amount"]["tags"] = [label("Custom.Business")]
    operations = additions(item, desired)
    assert operations[:2] == [
        dict(op="test", path="/version", value=0.2),
        dict(op="test", path="/columns/3/name", value="amount"),
    ]
    assert operations[2]["path"] == "/columns/3/tags"
    assert label("Custom.Business") in operations[2]["value"]


def test_snapshot_refresh_compares_description_without_edit_all():
    item = tagged()
    before = "Tabla silver de pagos sintéticos. Snapshot Iceberg 123."
    after = before.replace("123", "456")
    item["description"] = before
    client = Mock()
    client.entity.return_value = {"id": "payments"}
    required = expected("silver", "payments", list(targets(item))[1:])
    assert reconcile_tags(client, item, required, after)
    client.patch.assert_called_once_with(
        "tables",
        item["id"],
        [
            dict(op="test", path="/description", value=before),
            dict(op="add", path="/description", value=after),
        ],
    )
    item["description"] = "Descripción de la persona responsable"
    with pytest.raises(ValueError, match="manual"):
        reconcile_tags(client, item, required, after)
    assert client.patch.call_count == 1


def test_publisher_requires_column_readback():
    client = Mock()
    table = tagged()
    modified = deepcopy(table)
    targets(modified)["amount"]["tags"] = []
    client.entity.side_effect = [table, {"id": "payments"}, modified]
    client.put.return_value = table
    with pytest.raises(ValueError, match="incompleta"):
        publish(
            client,
            databaseSchema="edep_lake.edep.silver",
            name="payments",
            tableType="Iceberg",
            description="test",
            columns=table["columns"],
        )
    assert "columns" in client.entity.call_args.kwargs["fields"].split(",")


def test_explicit_lineage_follows_actual_aliases_and_excludes_unrelated_names():
    spec = mapping("silver.authorizations", "silver.payments", [])
    assert spec["authorized_amount"] == "amount"
    assert spec["approved_at"] == "occurred_at"
    assert not {"status", "source_version", "amount"} & spec.keys()
    spec = mapping("silver.payments", "silver.disputes", [])
    assert spec["captured"] == "amount" and "amount" not in spec
    assert mapping("silver.merchants", "gold.dim_merchant", [])["valid_from"] == "valid_from"


def test_semantic_fields_have_explicit_inputs_or_a_documented_literal():
    for name, (src, fields) in VIEWS.items():
        spec = mapping("gold." + src, "semantic." + name, [])
        assert set(fields) == spec.keys()
        assert all(
            v or (name, k) == ("dispute_metrics", "cohort_maturity") for k, v in spec.items()
        )
    assert SEMANTIC_INPUTS["payment_activity", "captured_amount"] == "amount status"
    with pytest.raises(ValueError, match="no declarada"):
        mapping("gold.fct_disputes", "semantic.payment_activity", [])


def test_a_table_edge_alone_does_not_validate_lineage():
    src = entity("edep_lake.edep.silver.cards", "customer_id", "card_id")
    dst = entity("edep_lake.edep.silver.authorizations", "customer_id", "card_id")
    edge = dict(fromEntity=src["id"], toEntity=dst["id"])
    client = Mock()
    graph = client.get.return_value = dict(upstreamEdges=[edge])
    with pytest.raises(ValueError, match="divergente"):
        reconcile(client, src, dst, write=False)
    client.put.assert_not_called()
    edge["lineageDetails"] = dict(columnsLineage=links(src, dst))
    assert reconcile(client, src, dst, write=False) == 2
    assert observed(graph, src, dst) == pairs(links(src, dst))
    edge["lineageDetails"]["columnsLineage"][0]["fromColumns"].append("obsolete.column")
    with pytest.raises(ValueError, match="sobran"):
        reconcile(client, src, dst, write=False)
    with pytest.raises(ValueError, match="sobran"):
        reconcile(client, src, dst, write=True)
    client.put.assert_not_called()
    dst["columns"].pop()
    with pytest.raises(ValueError, match="inexistente"):
        links(src, dst)


def test_every_asset_has_a_single_domain_and_a_compatible_product():
    assert set(DOMAIN_BY_TABLE) == TABLE_TERMS.keys()
    assert len(DOMAIN_BY_TABLE) == sum(len(v.split()) for v in ASSETS.values())
    for table, domain in DOMAIN_BY_TABLE.items():
        assert team_name(table) in TEAMS
        assert domain in DOMAINS
        assert {PRODUCTS[k][0] for k in product_names(table)} == {domain}
    assert product_names("mart_reconciliation") == {"FinancialReconciliation"}
    assert product_names("merchant_performance") == {"MerchantPerformance"}
    assert product_names("payment_activity") == {"PaymentAnalytics"}


def test_legacy_assignment_preserves_other_products_and_respects_manual_changes():
    client = Mock()
    client.entity.return_value = {"id": "finance"}
    item = tagged()
    item["owners"] = [dict(type="user", name="edep_publisher")]
    item["dataProducts"].append(dict(fullyQualifiedName="OtherProduct"))
    fields = assignment(client, "fct_settlements", item)
    assert fields["dataProducts"] == ["FinancialReconciliation", "OtherProduct"]
    assert fields["domains"] == ["Settlement"]
    assert fields["owners"] == [dict(type="team", id="finance")]
    with pytest.raises(ValueError, match="asignación"):
        verify_assignment(item)
    item["owners"][0]["name"] = "human_owner"
    with pytest.raises(ValueError, match="propietario"):
        assignment(client, "fct_settlements", item)
    item["owners"] = []
    item["domains"] = [dict(fullyQualifiedName="AnotherDomain")]
    with pytest.raises(ValueError, match="dominio"):
        assignment(client, "fct_settlements", item)


def test_reviewed_schema_prevents_new_fields_being_marked_internal():
    assert set(COLUMNS) == set(TABLE_TERMS)
    with pytest.raises(ValueError, match="clasificación"):
        expected("silver", "cards", ["customer_id", "email"])
    with pytest.raises(ValueError, match="duplicados"):
        expected("silver", "cards", ["card_id", "card_id"])
    row = tagged()
    targets(row)["customer_id"]["tags"].append(label("EdepFinanzas.Tarjeta"))
    with pytest.raises(ValueError, match="inesperada"):
        verify_table(row)


def test_rejected_suggestion_and_stricter_review_are_respected(monkeypatch):
    monkeypatch.setitem(REJECTED_SUGGESTIONS, ("silver", "payments", "customer_id"), "fixture")
    customer = expected("silver", "payments", ["customer_id"])["customer_id"]
    assert "SyntheticPII.Identifier" not in {x["tagFQN"] for x in customer}
    assert "Sensitivity.Restricted" in {x["tagFQN"] for x in customer}
    stricter = dict(label("Sensitivity.Restricted"), labelType="Manual")
    assert merge([stricter], [label("Sensitivity.Internal")]) == [stricter]
    assert merge([label("Sensitivity.Internal")], [label("Sensitivity.Restricted")]) == [
        label("Sensitivity.Restricted")
    ]
    with pytest.raises(ValueError, match="Conflicto"):
        merge(
            [dict(label("Sensitivity.Internal"), labelType="Manual")],
            [label("Sensitivity.Restricted")],
        )


def test_contract_uses_decimal_precision_and_scale():
    item = entity("edep_lake.edep.silver.payments", "amount")
    item["columns"][0].update(
        dataType="DECIMAL", dataTypeDisplay="decimal(18,2)", precision=18, scale=2
    )
    doc = dict(entity={"id": item["id"]}, schema=deepcopy(item["columns"]))
    verify_contract(item, doc)
    for field in ("scale", "precision"):
        altered = deepcopy(doc)
        altered["schema"][0][field] = 0
        with pytest.raises(ValueError, match="versión"):
            verify_contract(item, altered)


def test_no_rewriting_manual_metadata_or_existing_column_lineage():
    table = tagged()
    table["columns"][0]["description"] = "Texto de un responsable"
    client = Mock()
    client.entity.side_effect = [table, {"id": "payments"}, table]
    publish(
        client,
        databaseSchema="edep_lake.edep.silver",
        name="payments",
        tableType="Iceberg",
        description="test",
        columns=table["columns"],
    )
    client.patch.assert_not_called()
    client.put.assert_not_called()
    client.entity.side_effect = [table, {"id": "payments"}]
    with pytest.raises(ValueError, match="manual"):
        publish(
            client,
            databaseSchema="edep_lake.edep.silver",
            name="payments",
            tableType="Iceberg",
            description="nuevo",
            columns=table["columns"],
        )
    client.patch.assert_not_called()
    src = entity("edep_lake.edep.silver.cards", "customer_id", "card_id")
    dst = entity("edep_lake.edep.silver.authorizations", "customer_id", "card_id")
    manual = dict(
        fromEntity=src["id"],
        toEntity=dst["id"],
        lineageDetails=dict(columnsLineage=links(src, dst), description="manual"),
    )
    client.get.return_value = dict(upstreamEdges=[manual])
    assert reconcile(client, src, dst, write=True) == 2
    client.put.assert_not_called()


def test_all_declared_inputs_and_outputs_are_real_columns():
    for src, dst in EDGES + RISK_EDGES:
        source = entity("edep_lake.edep." + src, *COLUMNS[src.split(".")[1]].split())
        target = entity("edep_lake.edep." + dst, *COLUMNS[dst.split(".")[1]].split())
        assert links(source, target)
    for view, (name, _) in VIEWS.items():
        source = entity("edep_lake.edep.gold." + name, *COLUMNS[name].split())
        target = entity("edep_pg.warehouse.semantic." + view, *COLUMNS[view].split())
        assert links(source, target)


def test_semantic_mapping_matches_sql_projection():
    root = Path(__file__).resolve().parents[2]
    sql = (root / "infrastructure/init/migrations/warehouse/V0006__semantic_views.sql").read_text()
    # Cada proyección extrae los campos de payload antes de publicar la vista.
    expressions = [
        line.strip()
        for line in sql.splitlines()
        if ("payload->>" in line and " AS " in line) or "AS cohort_maturity" in line
    ]
    for view, (source, fields) in VIEWS.items():
        spec = mapping("gold." + source, "semantic." + view, [])
        for field in fields:
            expression = expressions.pop(0)
            assert expression.rstrip(",").endswith(" AS " + field)
            assert set(re.findall(r"payload->>'([a-z_]+)'", expression)) == set(spec[field].split())
    assert not expressions
