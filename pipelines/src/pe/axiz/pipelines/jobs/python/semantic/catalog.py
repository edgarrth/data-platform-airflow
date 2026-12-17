"""Verificación por lectura de contratos y linaje de cada vista de la release."""

import re
from contextlib import closing

from ..governance.bindings import publish as publish_table
from ..governance.bindings import verify_contract, verify_table
from ..governance.catalog import Catalog
from ..governance.fields import RISK_EVALUATION_MART
from ..governance.inventory import BASE
from ..governance.lineage import reconcile
from .model import RISK_VIEWS, VIEWS, views_for

PREFIX = "edep_pg.warehouse."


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


def release_views(db, key):
    row = db.execute(
        "SELECT body->'snapshot_ids' FROM ops.semantic_manifest WHERE semantic_release_id=%s",
        (key,),
    ).fetchone()
    if not row:
        raise ValueError("Falta el manifiesto semántico")
    return views_for(row[0]), RISK_EVALUATION_MART in row[0]


def inspect(key, *, active=False, publish=False, selection=None):
    results = {}
    schema = "semantic" if active else "semantic_candidate"
    views, model_metrics = (VIEWS, False) if selection is None else selection
    with closing(Catalog()) as c:
        for name, (src, fields) in views.items():
            fqn = PREFIX + schema + "." + name
            cols = list(columns(fields))
            desc = f"Vista de pagos sintéticos. Origen Gold {src}. Versión semántica {key}. Los importes requieren moneda. Recalcular tasas sobre sus componentes."
            if publish:
                item = publish_table(
                    c,
                    name=name,
                    tableType="View",
                    databaseSchema=PREFIX + schema,
                    columns=cols,
                    description=desc,
                )
            else:
                item = c.entity("tables", fqn, fields="columns,owners,domains,tags,dataProducts")
                verify_table(item)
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
            verify_contract(item, doc)
            if [(v["name"], v["dataType"], v["dataTypeDisplay"]) for v in item["columns"]] != [
                (v["name"], v["dataType"], v["dataTypeDisplay"]) for v in cols
            ]:
                raise ValueError("Contrato semántico divergente " + name)
            source = c.entity("tables", BASE + "gold." + src)
            reconcile(c, source, item, write=publish)
            results[name] = dict(table=item["id"], contract=doc["id"], source=source["id"])
            if model_metrics and name in RISK_VIEWS:
                metrics = c.entity("tables", BASE + "gold." + RISK_EVALUATION_MART)
                reconcile(c, metrics, item, write=publish)
                results[name]["model_source"] = metrics["id"]
    return results


def acknowledge(db, key):
    if not db.execute(
        "SELECT 1 FROM ops.active_semantic_release WHERE model='payments' AND semantic_release_id=%s",
        (key,),
    ).fetchone():
        raise ValueError("STALE_RELEASE")
    inspect(key, active=True, publish=True, selection=release_views(db, key))
    confirmed = db.execute(
        """UPDATE ops.semantic_manifest SET acknowledged_at=coalesce(acknowledged_at,clock_timestamp())
      WHERE semantic_release_id=%s AND published_at IS NOT NULL
        AND EXISTS(SELECT 1 FROM ops.active_semantic_release a WHERE a.model='payments'
        AND a.semantic_release_id=ops.semantic_manifest.semantic_release_id)
        RETURNING semantic_release_id""",
        (key,),
    ).fetchone()
    if not confirmed:
        raise ValueError("STALE_RELEASE")
    return key
