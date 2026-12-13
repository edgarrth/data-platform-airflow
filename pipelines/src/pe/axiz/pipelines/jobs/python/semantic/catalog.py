"""Verificación por lectura de contratos y linaje de cada vista de la release."""

import re
from contextlib import closing

from ..governance.catalog import Catalog
from ..governance.inventory import BASE
from .model import VIEWS

PREFIX = "edep_pg.warehouse."
DERIVED = {"eligible_flag": "status", "approved_flag": "status", "status": "unexplained"}


def columns(fields):
    for name, (_, kind) in fields.items():
        tag = kind.split("(")[0]
        field = dict(
            name=name,
            dataType={"text": "STRING", "numeric": "DECIMAL"}.get(tag, tag.upper()),
            dataTypeDisplay=kind,
        )
        if tag == "numeric":
            field["precision"], field["scale"] = map(int, re.findall(r"\d+", kind))
        yield field


def edge(c, source, dest, fields):
    names = {col["name"]: col["fullyQualifiedName"] for col in source["columns"]}
    links = []
    for col in dest["columns"]:
        name = col["name"]
        original = fields[name][0]
        if original not in names:
            original = DERIVED.get(name)
        if original in names:
            links.append(dict(fromColumns=[names[original]], toColumn=col["fullyQualifiedName"]))
    c.put(
        "lineage",
        edge=dict(
            fromEntity=dict(type="table", id=source["id"]),
            toEntity=dict(type="table", id=dest["id"]),
            lineageDetails=dict(columnsLineage=links),
        ),
    )
    graph = c.get("lineage/table/" + dest["id"], upstreamDepth=1, downstreamDepth=0)
    if not any(e["fromEntity"] == source["id"] for e in graph["upstreamEdges"]):
        raise ValueError("Linaje semántico incompleto")


def inspect(key, *, active=False, publish=False):
    results = {}
    schema = "semantic" if active else "semantic_candidate"
    with closing(Catalog()) as c:
        owner = c.entity("users", "edep_publisher")
        for name, (src, fields) in VIEWS.items():
            fqn = PREFIX + schema + "." + name
            cols = list(columns(fields))
            desc = f"Vista de pagos sintéticos. Origen Gold {src}. Versión semántica {key}. Los importes requieren moneda. Recalcular tasas sobre sus componentes."
            if publish:
                c.put(
                    "tables",
                    name=name,
                    tableType="View",
                    databaseSchema=PREFIX + schema,
                    columns=cols,
                    domains=["PagosEDEP"],
                    dataProducts=["EdepPagos"],
                    owners=[dict(id=owner["id"], type="user")],
                    description=desc,
                    tags=[
                        dict(
                            tagFQN="EdepProteccion.Sintetico",
                            source="Classification",
                            labelType="Manual",
                            state="Confirmed",
                        )
                    ],
                )
            item = c.entity("tables", fqn, fields="owners,domains,tags,dataProducts")
            if item.get("description") != desc or not all(
                item.get(k) for k in ("owners", "domains", "tags", "dataProducts")
            ):
                raise ValueError("Metadatos divergentes " + name)
            contract = c.get(
                "dataContracts/entity", entityId=item["id"], entityType="table", missing=True
            )
            if not contract and publish:
                contract = c.put(
                    "dataContracts",
                    name="edep_" + schema + "_" + name,
                    entity=dict(id=item["id"], type="table"),
                    description="Contrato de consumo de " + name,
                    schema=cols,
                )
            if not contract:
                raise ValueError("Falta contrato " + name)
            doc = c.get("dataContracts/" + contract["id"])
            for actual in (item["columns"], doc["schema"]):
                if [(v["name"], v["dataType"], v["dataTypeDisplay"]) for v in actual] != [
                    (v["name"], v["dataType"], v["dataTypeDisplay"]) for v in cols
                ]:
                    raise ValueError("Contrato divergente " + name)
            source = c.entity("tables", BASE + "gold." + src)
            if publish:
                edge(c, source, item, fields)
            else:
                graph = c.get("lineage/table/" + item["id"], upstreamDepth=1, downstreamDepth=0)
                if not any(e["fromEntity"] == source["id"] for e in graph["upstreamEdges"]):
                    raise ValueError("Linaje ausente")
            results[name] = dict(table=item["id"], contract=doc["id"], source=source["id"])
    return results


def acknowledge(db, key):
    if not db.execute(
        "SELECT 1 FROM ops.active_semantic_release WHERE model='payments' AND semantic_release_id=%s",
        (key,),
    ).fetchone():
        raise ValueError("STALE_RELEASE")
    inspect(key, active=True, publish=True)
    db.execute(
        """UPDATE ops.semantic_manifest SET acknowledged_at=coalesce(acknowledged_at,clock_timestamp())
      WHERE semantic_release_id=%s AND published_at IS NOT NULL""",
        (key,),
    )
    return key
