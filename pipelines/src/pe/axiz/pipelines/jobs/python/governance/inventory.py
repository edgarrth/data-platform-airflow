"""G01 y G02. Esquema y snapshots de Polaris, entidades y linaje verificables en OM."""

import json
import re
from pathlib import Path

import requests

from . import additional_sources, bronze_assets, source_assets, stream_assets
from .bindings import publish
from .lineage import EDGES, reconcile
from .vocabulary import verify_vocabulary

BASE = "edep_lake.edep."
POLARIS = "http://polaris:8181/api/catalog"


def cuts(db):
    from ..processing.financial import latest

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
    return out


def sync(db, client):
    verify_vocabulary(client)
    active = cuts(db)
    tables = {}
    for name, fields in metadata(active):
        layer, table = name.split(".")
        columns = list(map(column, fields))
        item = publish(
            client,
            name=table,
            tableType="Iceberg",
            databaseSchema=BASE + layer,
            columns=columns,
            description=f"Tabla {layer} de pagos sintéticos. Snapshot Iceberg {active[name]}.",
        )
        if (
            not item.get("owners")
            or not item.get("domains")
            or not item.get("dataProducts")
            or not item.get("tags")
            or [k["name"] for k in item["columns"]] != [k["name"] for k in columns]
        ):
            raise ValueError("Ficha incompleta en " + name)
        tables[name] = item["fullyQualifiedName"]
    batch_assets = bronze_assets.sync(db, client)
    streams = stream_assets.inventory(db, client, write=True)
    origins = additional_sources.inventory(db, client, batch_assets, write=True)
    return (
        tables,
        batch_assets,
        streams,
        source_assets.inventory(db, client, batch_assets) + sum(map(len, origins.values())),
    )


def link_physical(db, client, tables, *, write):
    batch = bronze_assets.sync(db, client, write=False)
    streams = stream_assets.link(db, client, write=write)
    origins = source_assets.link(db, client, batch, streams, tables, write=write)
    other, extra = additional_sources.link(db, client, batch, streams, tables, write=write)
    auth = streams.get(source_assets.TOPIC)
    if auth:
        extra["silver.authorizations"] = [auth[1]]
    raw = bronze_assets.link(db, client, tables, write=write, sources=batch, extra=extra)
    return raw + len(streams) + origins + other


def link(db, client):
    sources = {k: client.entity("tables", BASE + k) for k in cuts(db)}
    count = 0
    for src, dst in EDGES:
        if dst not in sources or src not in sources:
            continue
        reconcile(client, sources[src], sources[dst], write=True)
        count += 1
    return count + link_physical(db, client, sources, write=True)
