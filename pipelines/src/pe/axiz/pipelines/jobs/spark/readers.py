"""Lecturas cruzadas de versiones confirmadas en el laboratorio."""

import json
import os
import re
import resource
import sys
import time
from contextlib import closing
from pathlib import Path
from uuid import UUID

import requests

from ..python.processing.plans import digest
from . import runtime
from .lab import FIELDS, fingerprint, save, totals_by_currency

URL = "http://polaris:8181/api/catalog"
ENDPOINT = "http://rustfs:9000"


def token(role):
    data = json.loads(Path("/run/spark", role + ".json").read_text())
    result = requests.post(
        URL + "/v1/oauth/tokens",
        headers={"Polaris-Realm": "POLARIS"},
        data=dict(
            grant_type="client_credentials",
            client_id=data["clientId"],
            client_secret=data["clientSecret"],
            scope="PRINCIPAL_ROLE:ALL",
        ),
        timeout=10,
    )
    result.raise_for_status()
    return result.json()["access_token"]


def versions(db, run):
    entries = {}
    for process, ref, result, sha in db.execute(
        "SELECT process,input_ref,result,sha256 FROM control.lab_experiment WHERE experiment=%s AND process IN ('P21','P22')",
        (run,),
    ):
        if digest([ref, result]) != sha:
            raise ValueError("Evidencia modificada")
        entries[process] = (ref, result)
    if set(entries) != {"P21", "P22"} or entries["P21"][0] != entries["P22"][0]:
        raise ValueError("Faltan dos versiones del mismo corte")
    a, b = entries["P21"][1], entries["P22"][1]
    if (
        a["after"] != b["after"]
        or a["before"] != b["before"]
        or not re.fullmatch(r"lake\.lab\.payments_[0-9a-f]{32}", a["table"])
        or not re.fullmatch("s3://format-lab/runs/" + run.hex + "/[0-9a-f]{32}/delta", b["table"])
    ):
        raise ValueError("Versiones divergentes")
    return a, b


def inspect(a, keys):
    from pyiceberg.catalog import load_catalog

    key, secret, session = keys
    catalog = load_catalog(
        "lake",
        **{
            "type": "rest",
            "uri": URL,
            "warehouse": "edep",
            "token": token("pyiceberg_reader"),
            "oauth2-server-uri": URL + "/v1/oauth/tokens",
            "scope": "PRINCIPAL_ROLE:ALL",
            "header.Polaris-Realm": "POLARIS",
            "s3.endpoint": ENDPOINT,
            "s3.region": "us-east-1",
            "s3.access-key-id": key,
            "s3.secret-access-key": secret,
            "s3.session-token": session,
        },
    )
    table = catalog.load_table(a["table"][5:])
    if table.current_snapshot().snapshot_id != a["current"]:
        raise ValueError("El snapshot actual ha cambiado")
    for label, version in (("before", "original"), ("after", "current")):
        rows = table.scan(
            snapshot_id=a[version], selected_fields=tuple(FIELDS.split(","))
        ).to_arrow()
        if (
            fingerprint(zip(*(rows[name].to_pylist() for name in FIELDS.split(",")), strict=True))
            != a[label]
        ):
            raise ValueError("Paridad PyIceberg fallida")
    return dict(files=len(list(table.scan().plan_files())), snapshots=len(table.metadata.snapshots))


def read(run, process):
    import duckdb

    with runtime.control() as db:
        db.execute("SELECT pg_advisory_lock(hashtextextended(%s,0))", (str(run),))
        if db.execute(
            "SELECT 1 FROM control.lab_experiment WHERE experiment=%s AND process=%s",
            (run, process),
        ).fetchone():
            return
        a, b = versions(db, run)
        credentials = runtime.config("lab_reader")
        keys = [
            credentials["login"],
            credentials["password"],
            credentials["extra"]["session_token"],
        ]
        result = {"pyiceberg": inspect(a, keys)}
        if process == "P24":
            result.update(
                dry_run=True,
                protected=[a["original"], a["current"], b["original"], b["current"]],
                parquet_files=len(b["parquet"]),
                removed=0,
            )
        else:
            config = {
                "threads": 1,
                "memory_limit": "384MB",
                "extension_directory": "/opt/edep/extensions",
                "autoinstall_known_extensions": "false",
            }
            with closing(duckdb.connect(config=config)) as conn:
                conn.execute("LOAD httpfs; LOAD delta; LOAD iceberg")
                conn.execute(
                    "CREATE SECRET objects (TYPE s3,KEY_ID ?,SECRET ?,SESSION_TOKEN ?,REGION 'us-east-1',ENDPOINT 'rustfs:9000',URL_STYLE 'path',USE_SSL false)",
                    keys,
                )
                conn.execute(
                    "CREATE SECRET polaris (TYPE iceberg,TOKEN ?)", [token("duckdb_reader")]
                )
                conn.execute(
                    f"ATTACH 'edep' AS lake (TYPE iceberg, ENDPOINT '{URL}',SECRET polaris,ACCESS_DELEGATION_MODE 'none')"
                )
                for fmt, source, args in [
                    ("iceberg", a["table"] + " AT (VERSION => " + str(int(a["current"])) + ")", []),
                    ("delta", "delta_scan(?)", [b["table"]]),
                    (
                        "parquet",
                        "read_parquet(?)",
                        [["s3://format-lab/" + v["key"] for v in b["parquet"]]],
                    ),
                ]:
                    query = "SELECT " + FIELDS + " FROM " + source
                    measures = []
                    for _ in range(3 if process == "P25" else 1):
                        start = time.monotonic()
                        rows = conn.execute(query, args).fetchall()
                        measures.append(time.monotonic() - start)
                        if fingerprint(rows) != a["after"]:
                            raise ValueError("Discrepancia de contenido " + fmt)
                    result[fmt] = dict(
                        duckdb_seconds=measures,
                        rows=len(rows),
                        totals=totals_by_currency(rows),
                        checksum=fingerprint(rows),
                        plan=conn.execute("EXPLAIN " + query, args).fetchone()[1][:1800],
                    )
                result.update(
                    spark_s=[a["spark_read_s"], b["spark_read_s"]],
                    parquet_bytes=sum(v["bytes"] for v in b["parquet"]),
                    rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                    sha256=a["after"],
                )
        save(db, run, process, dict(snapshot=a["current"], version=b["current"]), result)


if __name__ == "__main__":
    if sys.argv[1] not in ("P23", "P24", "P25") or not os.path.isdir("/opt/edep/extensions"):
        raise ValueError("Entorno de lectura requerido")
    read(UUID(sys.argv[2]), sys.argv[1])
