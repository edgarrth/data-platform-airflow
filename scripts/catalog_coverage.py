"""Comprueba las asociaciones de negocio de los activos existentes de OpenMetadata."""

import argparse
from collections import Counter, defaultdict
from contextlib import closing

from pe.axiz.pipelines.jobs.python.bronze_paths import BATCH_ROOTS
from pe.axiz.pipelines.jobs.python.governance.bindings import (
    CDE,
    TABLE_TERMS,
    critical_element,
    direct,
    expected,
    missing_labels,
    reconcile_tags,
    targets,
    verify_contract,
)
from pe.axiz.pipelines.jobs.python.governance.bronze_assets import SERVICE, TARGETS
from pe.axiz.pipelines.jobs.python.governance.fields import RISK_EDGES, RISK_MART_EDGES
from pe.axiz.pipelines.jobs.python.governance.lineage import EDGES, links, observed, pairs
from pe.axiz.pipelines.jobs.python.governance.ownership import (
    fqns,
    verify_assignment,
    verify_organization,
)
from pe.axiz.pipelines.jobs.python.governance.vocabulary import GLOSSARY, TERMS, verify_vocabulary
from pe.axiz.pipelines.jobs.python.semantic.model import RISK_VIEWS, VIEWS

from scripts.evidence import ROOT, record


def inventory():
    for table in TABLE_TERMS:
        if table in VIEWS or table in RISK_VIEWS:
            for schema in ("semantic_candidate", "semantic"):
                yield f"edep_pg.warehouse.{schema}.{table}"
        else:
            schema = "gold" if table.startswith(("dim_", "fct_", "mart_")) else "silver"
            yield f"edep_lake.edep.{schema}.{table}"


def inspect_table(client, fqn, apply):
    layer, table = fqn.split(".")[-2:]

    def read():
        t = client.entity(
            "tables", fqn, fields="columns,tags,owners,domains,dataProducts", missing=True
        )
        if t and (t["fullyQualifiedName"] != fqn or t.get("deleted") or not t.get("columns")):
            raise ValueError("Ficha inválida " + fqn)
        return t

    item = read()
    if not item:
        return None
    columns = [c["name"] for c in item["columns"]]
    required = expected(layer, table, columns)
    changed = apply and reconcile_tags(client, item, required)
    if changed:
        updated = read()
        if (
            not updated
            or updated["id"] != item["id"]
            or columns != [c["name"] for c in updated["columns"]]
        ):
            raise ValueError("Cambio concurrente en " + fqn)
        item = updated
    contract = client.get(
        "dataContracts/entity", entityId=item["id"], entityType="table", missing=True
    )
    if contract:
        contract = client.get("dataContracts/" + contract["id"])
    issues = missing_labels(item, required)
    try:
        verify_assignment(item)
    except ValueError as exc:
        issues.append(("", str(exc)))
    try:
        verify_contract(item, contract)
    except ValueError as exc:
        issues.append(("", str(exc)))
    links = {}
    critical = {}
    suggested = []
    for field, entity in targets(item).items():
        for tag in direct(entity.get("tags", [])):
            key = tag["tagFQN"]
            if (
                tag["source"] == "Glossary"
                and key.startswith(GLOSSARY + ".")
                and tag["state"] == "Confirmed"
            ):
                links.setdefault(field, []).append(key)
            if (
                key == "CDE.Critical"
                and tag["state"] == "Confirmed"
                and critical_element(table, field)
            ):
                critical[field] = critical_element(table, field)
            if key == "SyntheticPII.Identifier" and tag["state"] == "Suggested":
                suggested.append(field)
    return dict(
        fqn=fqn,
        id=item["id"],
        version=item["version"],
        owners=sorted(fqns(item, "owners")),
        domains=sorted(fqns(item, "domains")),
        products=sorted(fqns(item, "dataProducts")),
        modified=changed,
        columns=len(columns),
        issues=issues,
        terms=links,
        cde=critical,
        pii_suggestions=suggested,
        fields_without_term=sorted(set(columns) - links.keys()),
    )


def audit_lineage(client):
    financial = "edep_lake.edep."
    edges = [
        (financial + src, financial + dst) for src, dst in (*EDGES, *RISK_EDGES, *RISK_MART_EDGES)
    ]
    edges += [
        (financial + "gold." + src, "edep_pg.warehouse." + schema + "." + name)
        for schema in ("semantic", "semantic_candidate")
        for name, (src, _) in {**VIEWS, **RISK_VIEWS}.items()
    ]
    physical = defaultdict(set)
    for dataset, tables in TARGETS.items():
        source = SERVICE + ".bronze." + BATCH_ROOTS[dataset].replace("/", ".")
        for name in tables:
            physical[financial + "silver." + name].add(source)
    targets = {dst for _, dst in edges} | physical.keys()
    entities = {
        fqn: client.entity("tables", fqn, fields="columns")
        for fqn in sorted({src for src, _ in edges} | targets)
    }
    graphs = {
        fqn: client.get("lineage/table/" + entities[fqn]["id"], upstreamDepth=1, downstreamDepth=0)
        for fqn in sorted(targets)
    }
    unexpected_sources = {}
    physical_lineage = []
    for target, graph in graphs.items():
        sources = {entities[src]["id"] for src, dst in edges if dst == target}
        upstream = {
            e["fromEntity"]
            for e in graph["upstreamEdges"]
            if e["toEntity"] == entities[target]["id"]
        }
        expected_names = physical.get(target, set())
        observed_containers = {
            node["id"]: node["fullyQualifiedName"]
            for node in (graph.get("nodes") or ())
            if node["id"] in upstream and node["type"] == "container"
        }
        matches = {key for key, fqn in observed_containers.items() if fqn in expected_names}
        extra = upstream - sources - matches
        if extra:
            unexpected_sources[target] = sorted(extra)
        if expected_names:
            names = {observed_containers[key] for key in matches}
            physical_lineage.append(
                dict(target=target, verified=sorted(names), missing=sorted(expected_names - names))
            )
    results = []
    for src, dst in edges:
        parent, child = entities[src], entities[dst]
        required = pairs(links(parent, child))
        actual = observed(graphs[dst], parent, child)
        results.append(
            dict(
                source=src,
                target=dst,
                verified=sorted(required & actual),
                missing=sorted(required - actual),
                unexpected=sorted(actual - required),
            )
        )
    return results, physical_lineage, unexpected_sources


def audit(client, apply=False):
    verify_organization(client)
    verify_vocabulary(client)
    names = list(inventory())
    rows = []
    missing = []
    errors = {}
    for fqn in names:
        try:
            item = inspect_table(client, fqn, apply)
        except (ValueError, KeyError, OSError) as exc:
            errors[fqn] = type(exc).__name__
            if apply:
                break
            continue
        if item is None:
            missing.append(fqn)
        else:
            rows.append(item)
    bindings = Counter(x for row in rows for x in row["cde"].values())
    used = {term for row in rows for terms in row["terms"].values() for term in terms}
    lineage, physical_lineage, unexpected_sources = (
        ([], [], {}) if missing or errors else audit_lineage(client)
    )
    covered = {row[k] for row in lineage for k in ("source", "target")}
    disconnected = sorted(set(names) - covered)
    mismatches = [r for r in lineage if r["missing"] or r["unexpected"] or not r["verified"]]
    counts = dict(
        edges=len(lineage) - len(mismatches),
        physical_edges=sum(len(row["verified"]) for row in physical_lineage),
        column_pairs=sum(len(r["verified"]) for r in lineage),
        assets=len(rows),
        columns=sum(r["columns"] for r in rows),
        terms=len(TERMS),
        linked_columns=sum(len(r["terms"].keys() - {""}) for r in rows),
        cde_columns=sum(bindings.values()),
        pii_suggestions=sum(len(r["pii_suggestions"]) for r in rows),
        changed=sum(r["modified"] for r in rows),
    )
    return dict(
        scope="catalog-labels-contracts-lineage",
        lineage=lineage,
        physical_lineage=physical_lineage,
        unexpected_sources=unexpected_sources,
        errors=errors,
        assets_without_declared_lineage=disconnected,
        full_governance_certified=False,
        status="FAILED"
        if missing
        or mismatches
        or errors
        or unexpected_sources
        or any(r["missing"] for r in physical_lineage)
        or any(r["issues"] for r in rows)
        else "PASS",
        expected=names,
        missing=missing,
        counts=counts,
        rows=rows,
        critical_bindings=dict(bindings),
        unrepresented_cde=sorted(CDE - bindings.keys()),
        unbound_terms=sorted(k for k in TERMS if GLOSSARY + "." + k not in used),
    )


def main():
    from pe.axiz.pipelines.jobs.python.governance.catalog import Catalog

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Actualizar etiquetas, equipos y productos del inventario de desarrollo",
    )
    args = parser.parse_args()
    with closing(
        Catalog(
            password=(ROOT / ".secrets/platform/runtime/om_publish").read_bytes(),
            base="http://127.0.0.1:8585/api/v1/",
        )
    ) as client:
        data = audit(client, args.apply)
    path = record("catalog-bindings", data)
    print(path.relative_to(ROOT), data["counts"], data["status"])
    print("Activos sin linaje declarado", data["assets_without_declared_lineage"])
    print("CDE sin representación", data["unrepresented_cde"])
    print("Términos sin enlace", data["unbound_terms"])
    if data["status"] != "PASS":
        raise SystemExit(1)


if __name__ == "__main__":
    main()
