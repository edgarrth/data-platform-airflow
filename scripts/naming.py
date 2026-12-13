"""Contrasta los identificadores de contratos, DDL y catálogos del laboratorio."""

import argparse
import json
import re
import subprocess
from pathlib import Path

import yaml

from scripts.evidence import ROOT, record
from scripts.status import COMPOSE

SQL_ID = re.compile(r"[a-z][a-z0-9]*(?:_[a-z0-9]+)*")
SERVICE_ID = re.compile(r"[a-z][a-z0-9]*(?:-[a-z0-9]+)*")
DDL = re.compile(
    r"\bCREATE\s+(?:OR\s+REPLACE\s+)?(?:TABLE|VIEW)\s+(?:IF\s+NOT\s+EXISTS\s+)?"
    r"([\w\"]+)\.([\w\"]+)",
    re.I,
)
FORBIDDEN = ("tbl_", "tb_", "t_", "brz_", "slv_", "gld_", "bronze_", "silver_", "gold_")


def identifier(name):
    if not SQL_ID.fullmatch(name) or len(name.encode()) > 63:
        raise ValueError("Identificador SQL no portable " + name)


def relation(schema, name):
    identifier(schema)
    identifier(name)
    if name.startswith(("tbl_", "tb_", "t_")):
        raise ValueError("Prefijo sin función de negocio " + name)
    if schema in ("silver", "gold", "gold_ml") and name.startswith(FORBIDDEN):
        raise ValueError("Capa redundante en " + name)
    if schema == "gold" and not name.startswith(("dim_", "fct_", "mart_")):
        raise ValueError("Rol dimensional ausente en " + name)
    if schema in ("silver", "gold_ml") and name.startswith(("dim_", "fct_", "mart_")):
        raise ValueError("Rol de Gold financiero fuera de su capa " + name)


def static():
    names = set()
    for path in (ROOT / "infrastructure/init/migrations").rglob("*.sql"):
        for schema, name in DDL.findall(path.read_text()):
            relation(schema, name)
            names.add((path.parent.name, schema, name))
    # Leer sólo los nombres y conservar las etiquetas de Compose como !reset.
    tree = yaml.compose((ROOT / "infrastructure/compose.yaml").read_text(), Loader=yaml.SafeLoader)
    entries = next(value for key, value in tree.value if key.value == "services")
    services = [key.value for key, _ in entries.value]
    for service in services:
        if not SERVICE_ID.fullmatch(service):
            raise ValueError("Nombre de servicio inválido " + service)
    registry = yaml.safe_load((ROOT / "pipelines/config/processing_registry.yaml").read_text())[
        "dags"
    ]
    for dag in registry:
        for key in (dag["dag_id"], *dag["mesh"]):
            if not SQL_ID.fullmatch(key):
                raise ValueError("Identificador de Airflow inválido " + key)
    if not names or len(registry) != 50 or len(services) != 36:
        raise ValueError("Inventario incompleto")
    return dict(sql_relations=len(names), services=len(services), dags=len(registry))


def catalog():
    import requests

    root = "http://polaris:8181/api/catalog/v1/"
    credentials = json.loads(Path("/run/spark/client.json").read_text())
    with requests.Session() as session:
        session.trust_env = False
        session.headers.update({"Polaris-Realm": "POLARIS"})
        response = session.post(
            root + "oauth/tokens",
            data={
                "grant_type": "client_credentials",
                "scope": "PRINCIPAL_ROLE:ALL",
                "client_id": credentials["clientId"],
                "client_secret": credentials["clientSecret"],
            },
            timeout=40,
        )
        response.raise_for_status()
        session.headers.update({"Authorization": "Bearer " + response.json()["access_token"]})
        result = {}
        for schema in ("silver", "gold", "gold_ml"):
            response = session.get(root + "edep/namespaces/" + schema + "/tables", timeout=40)
            response.raise_for_status()
            page = response.json()
            if page.get("next-page-token"):
                raise ValueError("Inventario truncado")
            result[schema] = sorted(row["name"] for row in page["identifiers"])
        return result


def live():
    # La imagen de Airflow no depende de los scripts de construcción del host.
    import inspect

    source = (
        "import json\nfrom pathlib import Path\n"
        + inspect.getsource(catalog)
        + "\nprint(json.dumps(catalog()))"
    )
    raw = subprocess.check_output(
        [*COMPOSE, "exec", "-T", "airflow-worker", "python", "-B", "-"],
        input=source,
        text=True,
        timeout=180,
    )
    tables = json.loads(raw)
    for schema, items in tables.items():
        if not items:
            raise ValueError("Sin tablas en " + schema)
        for name in items:
            relation(schema, name)
    return tables


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--live", action="store_true")
    result = static()
    if parser.parse_args().live:
        from scripts.bronze_inventory import inventory

        result["bronze"] = inventory()
        result["iceberg"] = live()
        print(record("naming", dict(status="PASS", **result)).relative_to(ROOT))
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
