"""M10. Inventario y comprobación del destino antes de una promoción."""

from contextlib import closing

from ...spark.history import FACTS
from ..governance.catalog import Catalog
from ..governance.inventory import BASE
from .datasets import MODELS

ALGORITHMS = {
    "credit": "LogisticRegression",
    "merchant": "GradientBoostingClassifier",
    "fraud": "RandomForestClassifier",
}


def certify_history(data):
    refs = {}
    with closing(Catalog()) as catalog:
        user = catalog.entity("users", "edep_publisher")
        for family, name in FACTS.items():
            entry = data[family]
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
            fqn = BASE + "gold." + name
            desc = f"Historia sintética de riesgo. Snapshot {entry['snapshot']}. Filas {entry['count']}. Sólo para evaluación en laboratorio."
            catalog.put(
                "tables",
                name=name,
                databaseSchema=BASE + "gold",
                tableType="Iceberg",
                columns=fields,
                description=desc,
                domains=["PagosEDEP"],
                dataProducts=["EdepPagos"],
                owners=[dict(type="user", id=user["id"])],
                tags=[
                    dict(
                        tagFQN="EdepProteccion.Restringido",
                        source="Classification",
                        labelType="Manual",
                        state="Confirmed",
                    )
                ],
            )
            item = catalog.entity("tables", fqn, fields="owners,tags")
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
            if [(c["name"], c["dataType"]) for c in doc["schema"]] != [
                (c["name"], c["dataType"]) for c in fields
            ]:
                raise ValueError("Contrato de riesgo incompatible")
            refs[family] = dict(table=item["id"], contract=doc["id"])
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


def register(catalog, family):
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
    fields = "mlFeatures,domains,dataProducts"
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
                description="Modelo de laboratorio sobre población sintética. Sin decisiones de crédito o bloqueo. Revisar evaluación y versión en Grafana.",
                domains=["PagosEDEP"],
                dataProducts=["EdepPagos"],
            ),
        )
        model = catalog.entity("mlmodels", fqn, fields=fields)
    verify_definition(model, family, features)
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
            identity = register(catalog, family)
            db.execute(
                """INSERT INTO ml_control.governance(candidate_id,entity_id,sha256)
              SELECT candidate_id,%s,sha256 FROM ml_control.candidate WHERE model_id=%s ON CONFLICT DO NOTHING""",
                (identity, name),
            )
    return len(MODELS)
