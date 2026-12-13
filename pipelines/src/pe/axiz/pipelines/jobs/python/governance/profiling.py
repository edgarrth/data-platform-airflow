"""Métricas agregadas de liquidaciones por snapshot Iceberg, sin muestras."""

import math
from contextlib import closing
from datetime import UTC, datetime

import requests

from .bindings import verify_table
from .inventory import BASE, POLARIS, cuts

TABLE = "silver.settlements"
FQN = BASE + TABLE
AMOUNTS = ("gross_amount", "fee", "net_amount")
FIELDS = (*AMOUNTS, "business_date", "currency")


def source(token, snap):
    response = requests.get(
        POLARIS + "/v1/edep/namespaces/silver/tables/settlements",
        headers={"Authorization": "Bearer " + token, "Polaris-Realm": "POLARIS"},
        timeout=15,
    )
    response.raise_for_status()
    meta = response.json()["metadata"]
    if (
        type(snap) is not int
        or snap <= 0
        or meta["current-snapshot-id"] != snap
        or meta["location"] != "s3://lakehouse/silver/settlements"
    ):
        raise ValueError("Snapshot inesperado de liquidaciones")
    version = next(s for s in meta["snapshots"] if s["snapshot-id"] == snap)
    if version["schema-id"] != meta["current-schema-id"]:
        raise ValueError("Esquema cambiado después del snapshot")
    return version["timestamp-ms"], int(version["summary"]["total-records"])


def validate_columns(table):
    verify_table(table)
    fields = {col["name"]: col for col in table["columns"]}
    for field in FIELDS:
        col = fields[field]
        kind = {"currency": "STRING", "business_date": "DATE"}.get(field, "DECIMAL")
        tags = {t["tagFQN"] for t in col["tags"] if t["source"] == "Classification"}
        if (
            col["dataType"] != kind
            or tags - {"Sensitivity.Internal", "EdepProteccion.Sintetico", "CDE.Critical"}
            or "Sensitivity.Internal" not in tags
        ):
            raise ValueError("Revisar clasificación antes de perfilar " + field)


def aggregate(conn, relation, stamp, snap, rows, width):
    metrics = ["count(*)", "max(business_date)"]
    for field in FIELDS:
        metrics.extend([f"count({field})", f"count(distinct {field})"])
        if field in AMOUNTS:
            metrics.extend(
                [f"min({field})", f"max({field})", f"quantile_cont({field},[0.25,0.5,0.75])"]
            )
    data = iter(conn.execute("SELECT " + ",".join(metrics) + " FROM " + relation).fetchone())
    size, newest = next(data), next(data)
    if size != rows:
        raise ValueError("Conteo distinto del snapshot de Polaris")
    # OpenMetadata guarda valores numéricos como double. Conservar los 64 bits.
    custom = [
        dict(name="iceberg_snapshot_high32", value=snap >> 32),
        dict(name="iceberg_snapshot_low32", value=snap & 0xFFFFFFFF),
    ]
    if newest is not None:
        lag = (datetime.fromtimestamp(stamp / 1000, UTC).date() - newest).days
        custom.append(dict(name="business_date_lag_days_at_commit_utc", value=lag))
    columns = []
    for field in FIELDS:
        count, distinct = next(data), next(data)
        col = dict(
            timestamp=stamp,
            name=field,
            valuesCount=count,
            distinctCount=distinct,
            nullCount=size - count,
        )
        if size:
            col["nullProportion"] = (size - count) / size
        if field in AMOUNTS:
            low, high, distribution = next(data), next(data), next(data)
            if count:
                first, median, third = map(float, distribution)
                col.update(
                    min=float(low),
                    max=float(high),
                    firstQuartile=first,
                    median=median,
                    thirdQuartile=third,
                )
        columns.append(col)
    return dict(
        tableProfile=dict(timestamp=stamp, rowCount=size, columnCount=width, customMetrics=custom),
        columnProfile=columns,
    )


def compute(snap, width):
    import duckdb

    from ...spark.readers import token
    from ...spark.runtime import config

    bearer = token("duckdb_reader")
    stamp, rows = source(bearer, snap)
    credentials = config("profile_reader")
    with closing(
        duckdb.connect(
            config=dict(
                threads=1,
                memory_limit="384MB",
                extension_directory="/opt/edep/extensions",
                autoinstall_known_extensions="false",
                max_temp_directory_size="0B",
            )
        )
    ) as conn:
        conn.execute("LOAD httpfs; LOAD iceberg")
        conn.execute(
            "CREATE SECRET objects (TYPE s3,KEY_ID ?,SECRET ?,SESSION_TOKEN ?,REGION 'us-east-1',ENDPOINT 'rustfs:9000',URL_STYLE 'path',USE_SSL false)",
            [credentials["login"], credentials["password"], credentials["extra"]["session_token"]],
        )
        conn.execute("CREATE SECRET polaris (TYPE iceberg,TOKEN ?)", [bearer])
        conn.execute(
            f"ATTACH 'edep' AS lake (TYPE iceberg, ENDPOINT '{POLARIS}',SECRET polaris,ACCESS_DELEGATION_MODE 'none')"
        )
        result = aggregate(
            conn, f"lake.silver.settlements AT (VERSION => {snap})", stamp, snap, rows, width
        )
    if source(bearer, snap) != (stamp, rows):
        raise ValueError("El snapshot cambió durante el perfilado")
    return result


def existing(client, table, expected):
    stamp = expected["timestamp"]
    path = (
        "tables/" + FQN + ("/tableProfile" if table else "." + expected["name"] + "/columnProfile")
    )
    found = [
        item
        for item in client.get(path, startTs=stamp - 1, endTs=stamp + 1)["data"]
        if item["timestamp"] == stamp
    ]
    if not found:
        return False
    if len(found) != 1:
        raise ValueError("Perfil duplicado")
    for key, value in expected.items():
        actual = found[0].get(key)
        if key == "customMetrics":
            actual = {m["name"]: m["value"] for m in actual or []}
            value = {m["name"]: m["value"] for m in value}
        if (
            isinstance(value, float)
            and isinstance(actual, (float, int))
            and math.isclose(actual, value, rel_tol=1e-12)
        ):
            continue
        if actual != value:
            raise ValueError("Divergencia de perfil en " + key)
    return True


def publish(client, item, profile):
    def visible():
        statuses = [existing(client, True, profile["tableProfile"])]
        statuses.extend(existing(client, False, col) for col in profile["columnProfile"])
        return all(statuses)

    if visible():
        return False
    client.call("PUT", "tables/" + item["id"] + "/tableProfile", profile)
    if not visible():
        raise ValueError("Perfil incompleto en OpenMetadata")
    return True


def profile_settlements(db, client):
    def table():
        item = client.entity("tables", FQN, fields="columns,tags,owners,domains,dataProducts")
        validate_columns(item)
        return item

    item = table()
    snap = cuts(db)[TABLE]
    profile = compute(snap, len(item["columns"]))
    current = table()
    if (
        item["id"] != current["id"]
        or item["version"] != current["version"]
        or snap != cuts(db)[TABLE]
    ):
        raise ValueError("Ficha o corte sustituidos durante el perfilado")
    return publish(client, current, profile)
