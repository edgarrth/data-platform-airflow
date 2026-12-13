"""Interoperabilidad de tablas vía REST. Los clientes consultan versiones lógicas."""

import json
from pathlib import Path

import duckdb
import pyarrow as pa
import requests
from pyiceberg.catalog import load_catalog

from scripts.evidence import ROOT
from scripts.lakehouse.catalog import CATALOG, OAUTH, REGION, SCOPE, STORAGE, token
from scripts.lakehouse.engine import BASE, FINAL, verify


def identity(folder: Path, name: str):
    clients = json.loads((folder / "clients.json").read_text())
    auth = json.loads((folder / "storage.json").read_text())
    return clients[name], auth["writer" if name.endswith("writer") else "reader"]


def iceberg(folder: Path, *, write: bool = False):
    client, keys = identity(folder, "lab_writer" if write else "pyiceberg_reader")
    return load_catalog(
        "lake",
        **{
            "type": "rest",
            "uri": CATALOG,
            "warehouse": "edep",
            "token": token(client),
            "oauth2-server-uri": OAUTH,
            "scope": SCOPE,
            "header.Polaris-Realm": "POLARIS",
            "s3.endpoint": STORAGE,
            "s3.region": REGION,
            "s3.access-key-id": keys["AccessKeyId"],
            "s3.secret-access-key": keys["SecretAccessKey"],
            "s3.session-token": keys["SessionToken"],
        },
    )


def connection(folder: Path, *, write: bool = False):
    client, keys = identity(folder, "lab_writer" if write else "duckdb_reader")
    db = duckdb.connect(
        config={
            "extension_directory": str(ROOT / "artifacts/duckdb"),
            "threads": 2,
            "memory_limit": "512MB",
            "autoinstall_known_extensions": "false",
        }
    )
    try:
        db.execute("LOAD httpfs; LOAD iceberg; LOAD delta")
        db.execute(
            """CREATE SECRET objects (TYPE s3,KEY_ID ?, SECRET ?,SESSION_TOKEN ?,
            REGION ?,ENDPOINT ?,URL_STYLE 'path',USE_SSL false)""",
            [
                keys["AccessKeyId"],
                keys["SecretAccessKey"],
                keys["SessionToken"],
                REGION,
                STORAGE.removeprefix("http://"),
            ],
        )
        db.execute("CREATE SECRET polaris (TYPE iceberg, TOKEN ?)", [token(client)])
        db.execute(f"""ATTACH 'edep' AS lake (TYPE iceberg, ENDPOINT '{CATALOG}',
            SECRET polaris, ACCESS_DELEGATION_MODE 'none')""")
        return db
    except Exception:
        db.close()
        raise


def py_read(folder: Path) -> dict:
    state = json.loads((folder / "iceberg-write.json").read_text())
    table = iceberg(folder).load_table("lab.payments")
    if (
        table.current_snapshot().snapshot_id != state["current"]
        or table.metadata.format_version != 2
    ):
        raise ValueError("Snapshot o versión de formato incorrectos")

    def rows(version):
        data = table.scan(
            snapshot_id=version, selected_fields=("transaction_id", "amount", "source_version")
        ).to_arrow()
        return list(zip(*[column.to_pylist() for column in data.columns], strict=True))

    return {
        "current": verify(rows(state["current"]), FINAL),
        "original": verify(rows(state["original"]), BASE),
    }


def duck_read(folder: Path) -> dict:
    state = json.loads((folder / "iceberg-write.json").read_text())
    with connection(folder) as db:

        def query(source):
            return db.execute(
                "SELECT transaction_id, amount, source_version FROM " + source
            ).fetchall()

        result = {}
        result["iceberg"] = verify(query("lake.lab.payments"), FINAL)
        for label, expected in (("original", BASE), ("current", FINAL)):
            snapshot = int(state[label])
            result[label] = verify(query(f"lake.lab.payments AT (VERSION => {snapshot})"), expected)
        result["parquet"] = verify(
            query("read_parquet('s3://format-lab/parquet/payments/*.parquet')"), FINAL
        )
        result["delta"] = verify(query("delta_scan('s3://format-lab/delta/payments')"), FINAL)
        return result


def append_clients(folder: Path) -> None:
    table = iceberg(folder, write=True).load_table("lab.pyappend")
    batch = pa.Table.from_pylist(
        [
            dict(zip(("transaction_id", "amount", "source_version"), row, strict=True))
            for row in BASE
        ],
        schema=table.schema().as_arrow(),
    )
    table.append(batch)
    with connection(folder, write=True) as db:
        db.execute("INSERT INTO lake.lab.duckappend VALUES ('p1',10.25,1),('p2',55.00,1)")


def denied(folder: Path) -> int:
    client, _ = identity(folder, "no_grants")
    headers = {"Authorization": "Bearer " + token(client), "Polaris-Realm": "POLARIS"}
    url = CATALOG + "/v1/edep/namespaces/lab/tables/payments"
    response = requests.get(url, headers=headers, timeout=10)
    if response.status_code not in (403, 404):
        raise PermissionError("Falta demostrar la denegación REST")
    privileged, _ = identity(folder, "pyiceberg_reader")
    headers["Authorization"] = "Bearer " + token(privileged)
    requests.get(url, headers=headers, timeout=10).raise_for_status()
    return response.status_code
