"""M10. Inventario y comprobación del destino antes de una promoción."""

from contextlib import closing

from ..governance.bindings import publish, verify_contract
from ..governance.catalog import Catalog
from ..governance.fields import FACTS, SILVER
from ..governance.inventory import BASE, metadata
from ..governance.lineage import reconcile
from ..governance.ownership import team_name
from . import cards
from .datasets import MODELS, read

ALGORITHMS = {
    "credit": "LogisticRegression",
    "merchant": "GradientBoostingClassifier",
    "fraud": "RandomForestClassifier",
}


def certify_history(db, parents, data):
    history = {**read(db, parents["P09"]), **read(db, parents["P27"])}
    entries = {
        **{"silver." + name: history[k] for k, name in SILVER.items()},
        **{"gold." + name: data[k] for k, name in FACTS.items()},
    }
    # Evita atribuir al catálogo un snapshot o esquema ajeno al corte materializado.
    for key, columns in metadata({k: v["snapshot"] for k, v in entries.items()}):
        if [(c["name"], c["type"]) for c in columns] != [
            (c["name"], c["type"]) for c in entries[key]["columns"]
        ]:
            raise ValueError("Esquema de riesgo divergente " + key)
    refs = {}
    assets = {}
    with closing(Catalog()) as catalog:
        for key, entry in entries.items():
            layer, name = key.split(".")
            fields = [
                dict(
                    name=c["name"],
                    dataType={"int": "INT", "string": "STRING", "double": "DOUBLE", "date": "DATE"}[
                        c["type"]
                    ],
                    dataTypeDisplay=c["type"],
                )
                for c in entry["columns"]
            ]
            desc = f"Historia sintética de riesgo. Snapshot {entry['snapshot']}. Filas {entry['count']}. Sólo para evaluación en laboratorio."
            item = publish(
                catalog,
                name=name,
                databaseSchema=BASE + layer,
                tableType="Iceberg",
                columns=fields,
                description=desc,
            )
            if not item["owners"] or not item["tags"] or item["description"] != desc:
                raise ValueError("Ficha incompleta")
            contract = catalog.get(
                "dataContracts/entity", entityId=item["id"], entityType="table", missing=True
            ) or catalog.put(
                "dataContracts",
                name="edep_" + name,
                entity=dict(type="table", id=item["id"]),
                description=desc,
                schema=fields,
            )
            doc = catalog.get("dataContracts/" + contract["id"])
            verify_contract(item, doc)
            assets[key] = item
            if layer == "gold":
                family = next(k for k, v in FACTS.items() if v == name)
                refs[family] = dict(table=item["id"], contract=doc["id"])
                reconcile(catalog, assets["silver." + SILVER[family]], item, write=True)
    return refs


def verify_definition(model, family, features):
    def signature(items):
        return [
            (
                item["name"],
                item["dataType"],
                [
                    (
                        src["name"],
                        src["dataType"],
                        src["dataSource"]["type"],
                        src["dataSource"]["id"],
                    )
                    for src in item.get("featureSources", [])
                ],
            )
            for item in items
        ]

    if (
        model["fullyQualifiedName"] != "edep_ml." + MODELS[family]
        or model["target"] != "label"
        or model["algorithm"] != ALGORITHMS[family]
        or model.get("deleted")
        or not model.get("description")
        or signature(model["mlFeatures"]) != signature(features)
        or "PagosEDEP" not in {r["name"] for r in model["domains"]}
        or "EdepPagos" not in {r["name"] for r in model["dataProducts"]}
    ):
        raise ValueError("La definición ML en el catálogo requiere revisión independiente")


def register(catalog, family, description):
    name = MODELS[family]
    parent = catalog.entity("tables", BASE + "gold." + FACTS[family])
    features = []
    for col in ("exposure", "activity", "ratio", "anomaly"):
        features.append(
            dict(
                name="log_exposure" if col == "exposure" else col,
                dataType="numerical",
                featureSources=[
                    dict(
                        name=col, dataSource=dict(id=parent["id"], type="table"), dataType="number"
                    )
                ],
            )
        )
    fqn = "edep_ml." + name
    fields = "mlFeatures,domains,dataProducts,owners"
    model = catalog.entity("mlmodels", fqn, fields=fields, missing=True)
    if model is None:
        catalog.call(
            "POST",
            "mlmodels",
            dict(
                name=name,
                service="edep_ml",
                algorithm=ALGORITHMS[family],
                target="label",
                mlFeatures=features,
                description=cards.HEADER,
                domains=["PagosEDEP"],
                dataProducts=["EdepPagos"],
            ),
        )
        model = catalog.entity("mlmodels", fqn, fields=fields)
    verify_definition(model, family, features)
    cards.publish(catalog, model, team_name(FACTS[family]), description)
    catalog.put(
        "lineage",
        edge=dict(
            fromEntity=dict(id=parent["id"], type="table"),
            toEntity=dict(id=model["id"], type="mlmodel"),
        ),
    )
    graph = catalog.get("lineage/mlmodel/" + model["id"], upstreamDepth=1, downstreamDepth=0)
    if not any(e["fromEntity"] == parent["id"] for e in graph["upstreamEdges"]):
        raise ValueError("Linaje ML ausente")
    return model["id"]


def sync(db):
    with closing(Catalog()) as catalog:
        for family, name in MODELS.items():
            description, events = cards.render(db, name)
            identity = register(catalog, family, description)
            if events:
                db.execute(
                    """UPDATE control.metadata_outbox SET status='DELIVERED' WHERE event_id=ANY(%s) AND status='PENDING' AND event_type='ML_EVALUATION'""",
                    (events,),
                )
            db.execute(
                """INSERT INTO ml_control.governance(candidate_id,entity_id,sha256)
              SELECT candidate_id,%s,sha256 FROM ml_control.candidate WHERE model_id=%s ON CONFLICT DO NOTHING""",
                (identity, name),
            )
    return len(MODELS)
