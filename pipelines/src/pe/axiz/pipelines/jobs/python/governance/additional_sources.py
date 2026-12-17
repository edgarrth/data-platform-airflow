"""Entidades nativas de maestros PostgreSQL, documentos MongoDB y referencias REST."""

from . import bronze_assets, source_assets

POSTGRES_MASTERS = ("customers", "cards", "merchants", "terminals")
MONGO_SERVICE = "edep_source_mongo"
MONGO_DATABASE = MONGO_SERVICE + ".source_disputes"
MONGO_SCHEMA = MONGO_DATABASE + ".default"
MONGO_FIELDS = {
    "disputes": (
        ("_id", "STRING"),
        ("transaction_id", "STRING"),
        ("amount", "DECIMAL"),
        ("currency", "STRING"),
        ("source_version", "BIGINT"),
        ("status", "STRING"),
        ("updated_at", "TIMESTAMPZ"),
        ("details", "JSON"),
    ),
    "investigations": (
        ("_id", "STRING"),
        ("dispute_id", "STRING"),
        ("updated_at", "TIMESTAMPZ"),
        ("status", "STRING"),
        ("source_version", "BIGINT"),
    ),
}
API_SERVICE = "edep_source_api"
API_COLLECTION = API_SERVICE + ".reference_data"
ENDPOINTS = ("customers", "fx-rates")
CDC_SILVER = {
    "cdc.pg.source.payments.customers": ("customer_history",),
    "cdc.pg.source.payments.merchants": ("merchant_history",),
    "cdc.mongo.source_disputes.disputes": ("disputes",),
    "cdc.mongo.source_disputes.investigations": ("disputes",),
    "payments.events.v1": ("payments",),
}
NATIVE_CDC = {
    "cdc.pg.source.payments.customers": ("master_data", "customers"),
    "cdc.pg.source.payments.merchants": ("master_data", "merchants"),
    "cdc.mongo.source_disputes.disputes": ("disputes", "disputes"),
    "cdc.mongo.source_disputes.investigations": ("disputes", "investigations"),
}
EXPECTED_ASSETS = len(POSTGRES_MASTERS) + len(MONGO_FIELDS) + len(ENDPOINTS)
EXPECTED_EDGES = EXPECTED_ASSETS + len(NATIVE_CDC) + len(CDC_SILVER)


def provision(admin):
    admin.put(
        "services/databaseServices",
        name=MONGO_SERVICE,
        serviceType="MongoDB",
        description="Colecciones de disputas e investigaciones sintéticas.",
    )
    admin.put("databases", name="source_disputes", service=MONGO_SERVICE)
    admin.put("databaseSchemas", name="default", database=MONGO_DATABASE)
    admin.put(
        "services/apiServices",
        name=API_SERVICE,
        serviceType="Rest",
        description="API de perfiles de clientes y tipos de cambio.",
    )
    admin.put("apiCollections", name="reference_data", service=API_SERVICE)


def routes(db, dataset, pipeline):
    rows = db.execute(
        """SELECT DISTINCT o.route FROM control.source_ingestion_observation o
           JOIN control.data_batch b ON b.batch_id=o.batch_id AND b.attempt_id=o.attempt_id
           JOIN control.data_publication p ON p.batch_id=b.batch_id AND p.dataset=b.dataset
           JOIN control.extraction_window w ON w.batch_id=b.batch_id
           WHERE b.dataset=%s AND w.pipeline_id=%s AND b.state='COMMITTED'
             AND p.target_type='BRONZE' AND p.status='COMMITTED' AND p.target_ref=b.manifest_uri""",
        (dataset, pipeline),
    ).fetchall()
    return {name for (name,) in rows}


def endpoint(client, name, *, write):
    key = API_COLLECTION + "." + name
    url = "http://source-api:8000/v1/" + name
    current = client.entity("apiEndpoints", key, fields="owners,tags", missing=True)
    owner = {"id": client.entity("teams", "data_governance")["id"], "type": "team"}
    if current is None and write:
        client.put(
            "apiEndpoints",
            name=name,
            apiCollection=API_COLLECTION,
            endpointURL=url,
            requestMethod="GET",
            owners=[owner],
            tags=[bronze_assets.tag("Sensitivity.Restricted")],
        )
        current = client.entity("apiEndpoints", key, fields="owners,tags")
    if (
        not current
        or current.get("fullyQualifiedName") != key
        or current.get("deleted")
        or current.get("endpointURL") != url
        or current.get("requestMethod") != "GET"
        or owner["id"] not in {ref["id"] for ref in current.get("owners") or ()}
        or "Sensitivity.Restricted" not in {tag["tagFQN"] for tag in current.get("tags") or ()}
    ):
        raise ValueError("Ficha REST divergente " + key)
    return current


def inventory(db, client, batch, *, write):
    result = {}
    if "master_data" in batch:
        observed = routes(db, "master_data", "master_data_ingestion")
        result["master_data"] = {
            name: source_assets.table(
                client,
                source_assets.SCHEMA,
                name,
                source_assets.columns(name),
                "payments_data",
                "Tabla PostgreSQL capturada en el corte de maestros de P06.",
                write=write,
            )
            for name in POSTGRES_MASTERS
            if name in observed
        }
    if "disputes" in batch:
        observed = routes(db, "disputes", "disputes_ingestion")
        result["disputes"] = {
            name: source_assets.table(
                client,
                MONGO_SCHEMA,
                name,
                [dict(name=field, dataType=kind) for field, kind in fields],
                "data_governance",
                "Colección MongoDB del contrato de P07.",
                write=write,
            )
            for name, fields in MONGO_FIELDS.items()
            if name in observed
        }
    if "customer_fx" in batch:
        observed = routes(db, "customer_fx", "customer_fx_api_ingestion")
        result["customer_fx"] = {
            name: endpoint(client, name, write=write) for name in ENDPOINTS if name in observed
        }
    return result


def link(db, client, batch, streams, tables, *, write):
    sources = inventory(db, client, batch, write=False)
    extra = {}
    count = 0
    for name, assets in sources.items():
        bronze_assets.verify_edges(
            client,
            list(assets.values()),
            batch[name],
            write=write,
            target_type="container",
            source_type="apiEndpoint" if name == "customer_fx" else "table",
        )
        count += len(assets)
    for name, (dataset, entity) in NATIVE_CDC.items():
        origin = sources.get(dataset, {}).get(entity)
        if name in streams and origin:
            bronze_assets.verify_edges(
                client,
                [origin],
                streams[name][0],
                write=write,
                source_type="table",
                target_type="topic",
            )
            count += 1
    for topic, targets in CDC_SILVER.items():
        if topic in streams:
            for name in targets:
                key = "silver." + name
                if key in tables:
                    extra.setdefault(key, []).append(streams[topic][1])
    if not write and count + sum(map(len, extra.values())) != EXPECTED_EDGES:
        raise ValueError("Falta evidencia de origen o CDC para las rutas Bronze")
    return count, extra
