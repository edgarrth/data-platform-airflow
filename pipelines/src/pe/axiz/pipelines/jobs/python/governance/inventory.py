"""G01 y G02. Esquema y snapshots de Polaris, entidades y linaje verificables en OM."""

import json
import re
from pathlib import Path

import requests

from ..processing.financial import latest

BASE = "edep_lake.edep."
POLARIS = "http://polaris:8181/api/catalog"
PARENTS = {
    "dim_date": ["silver.payments"],
    "dim_currency": ["silver.fx_rates"],
    "dim_customer": ["silver.customers"],
    "dim_merchant": ["silver.merchants"],
    "fct_authorizations": ["silver.authorizations"],
    "fct_payments": ["silver.payments", "gold.dim_merchant"],
    "fct_settlements": ["silver.settlements"],
    "fct_disputes": ["silver.disputes", "silver.payments"],
    "mart_daily_payment_metrics": ["gold.fct_payments", "gold.fct_authorizations"],
    "mart_merchant_metrics": ["gold.fct_payments", "gold.fct_disputes", "gold.fct_settlements"],
    "mart_reconciliation": ["gold.fct_settlements"],
    "mart_risk_disputes": ["gold.mart_merchant_metrics", "gold.fct_disputes"],
}
EDGES = [(src, "gold." + dst) for dst, parents in PARENTS.items() for src in parents] + [
    ("silver.authorizations", "silver.payments"),
    ("silver.payments", "silver.settlements"),
    ("silver.payments", "silver.disputes"),
    ("silver.cards", "silver.authorizations"),
    ("silver.merchants", "silver.authorizations"),
]


def cuts(db):
    results = {
        "silver." + name: snap
        for item in latest(db).values()
        for name, snap in item["snapshots"].items()
    }
    row = db.execute(
        "SELECT release_id,snapshots FROM control.gold_candidate WHERE built_at IS NOT NULL ORDER BY built_at DESC LIMIT 1"
    ).fetchone()
    if row:
        results.update({"gold." + k: v for k, v in row[1].items()})
    return results


def metadata(names):
    principal = json.loads(Path("/run/spark/client.json").read_text())
    token = requests.post(
        POLARIS + "/v1/oauth/tokens",
        headers={"Polaris-Realm": "POLARIS"},
        data={
            "grant_type": "client_credentials",
            "client_id": principal["clientId"],
            "client_secret": principal["clientSecret"],
            "scope": "PRINCIPAL_ROLE:ALL",
        },
        timeout=10,
    )
    token.raise_for_status()
    for name, snap in names.items():
        if not re.fullmatch(r"(silver|gold)\.[a-z_]+", name):
            raise ValueError("Nombre de tabla no válido")
        namespace, table = name.split(".")
        result = requests.get(
            f"{POLARIS}/v1/edep/namespaces/{namespace}/tables/{table}",
            headers={
                "Authorization": "Bearer " + token.json()["access_token"],
                "Polaris-Realm": "POLARIS",
            },
            timeout=15,
        )
        result.raise_for_status()
        meta = result.json()["metadata"]
        if snap != meta["current-snapshot-id"]:
            raise ValueError("Snapshot ajeno al candidato " + name)
        schema = next(s for s in meta["schemas"] if s["schema-id"] == meta["current-schema-id"])
        yield name, schema["fields"]


def column(field):
    raw = field["type"]
    tag = raw.split("(")[0]
    kind = {"long": "BIGINT", "timestamptz": "TIMESTAMPZ", "binary": "BYTES"}.get(tag, tag.upper())
    out = dict(name=field["name"], dataType=kind, dataTypeDisplay=raw)
    if tag == "decimal":
        out["precision"], out["scale"] = map(int, re.findall(r"\d+", raw))
    if "beneficiary_account" in field["name"] or field["name"] in ("card_id", "customer_id"):
        out["tags"] = [
            dict(
                tagFQN="EdepProteccion.Restringido",
                source="Classification",
                labelType="Manual",
                state="Confirmed",
            )
        ]
    return out


def sync(db, client):
    active = cuts(db)
    owner = client.entity("users", "edep_publisher")
    tables = {}
    for name, fields in metadata(active):
        layer, table = name.split(".")
        columns = list(map(column, fields))
        result = client.put(
            "tables",
            name=table,
            tableType="Iceberg",
            databaseSchema=BASE + layer,
            columns=columns,
            domains=["PagosEDEP"],
            dataProducts=["EdepPagos"],
            owners=[dict(id=owner["id"], type="user")],
            tags=[
                dict(
                    tagFQN="EdepProteccion.Sintetico",
                    source="Classification",
                    labelType="Manual",
                    state="Confirmed",
                )
            ],
            description=f"Tabla {layer} de pagos sintéticos. Snapshot Iceberg {active[name]}.",
        )
        item = client.entity("tables", BASE + name, fields="owners,domains,tags,dataProducts")
        if (
            item["id"] != result["id"]
            or not item.get("owners")
            or not item.get("domains")
            or not item.get("dataProducts")
            or not item.get("tags")
            or [k["name"] for k in item["columns"]] != [k["name"] for k in columns]
        ):
            raise ValueError("Ficha incompleta en " + name)
        tables[name] = item["fullyQualifiedName"]
    return tables


def link(db, client):
    sources = {k: client.entity("tables", BASE + k) for k in cuts(db)}
    count = 0
    for src, dst in EDGES:
        if dst not in sources or src not in sources:
            continue
        parent = sources[src]
        child = sources[dst]
        fields = {c["name"]: c["fullyQualifiedName"] for c in parent["columns"]}
        columns = [
            dict(fromColumns=[fields[c["name"]]], toColumn=c["fullyQualifiedName"])
            for c in child["columns"]
            if c["name"] in fields
        ]
        edge = dict(
            fromEntity=dict(type="table", id=parent["id"]),
            toEntity=dict(type="table", id=child["id"]),
        )
        if columns:
            edge["lineageDetails"] = dict(columnsLineage=columns)
        client.put("lineage", edge=edge)
        graph = client.get("lineage/table/" + child["id"], upstreamDepth=1, downstreamDepth=0)
        if not any(e["fromEntity"] == parent["id"] for e in graph["upstreamEdges"]):
            raise ValueError("Arista ausente " + src + " → " + dst)
        count += 1
    return count
