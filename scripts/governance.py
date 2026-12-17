"""Compara la matriz DAMA del README con el catálogo local y las tareas observadas."""

import re
from contextlib import closing

from pe.axiz.pipelines.jobs.python.governance.catalog import Catalog

from scripts.evidence import ROOT, record

AREAS = {
    "Data Governance",
    "Data Architecture",
    "Data Modeling & Design",
    "Data Storage & Operations",
    "Data Security",
    "Data Integration & Interoperability",
    "Document & Content Management",
    "Reference & Master Data",
    "Data Warehousing & BI",
    "Metadata Management",
    "Data Quality Management",
}


def documented_assets(readme, graph):
    start, end = "<!-- governance:start -->", "<!-- governance:end -->"
    if (
        readme.count(start) != 1
        or readme.count(end) != 1
        or readme.index(start) > readme.index(end)
    ):
        raise ValueError("Faltan los delimitadores de la matriz DAMA")
    table = readme.split(start)[1].split(end)[0].strip().splitlines()
    rows = [[cell.strip() for cell in row.strip("|").split("|")] for row in table[2:]]
    if (
        len(rows) != len(AREAS)
        or any(len(row) != 4 for row in rows)
        or {r[0] for r in rows} != AREAS
    ):
        raise ValueError("Matriz DAMA incompleta")
    for area, control, check, links in rows:
        api = re.search(r"/tables/name/([^ )]+)\)", links)
        task = re.search(r"(G0[1-4]) `([a-z_]+)`", check)
        if not api or not task or not control or "AT-" not in check:
            raise ValueError("Sin referencias suficientes en " + area)
        key = api[1]
        code, task_name = task.groups()
        block = graph.partition("## " + code + " ")[2].split("\n## ")[0]
        if f"/table/{key})" not in links or f"`{task_name}`" not in block:
            raise ValueError("Referencia de catálogo o tarea inválida en " + area)
        yield area, key, f"{code}/{task_name}"


def main():
    folder = ROOT / "artifacts/reports"
    assets = list(
        documented_assets((ROOT / "README.md").read_text(), (folder / "grafo.md").read_text())
    )
    base = "http://127.0.0.1:8585/api/v1/"
    data = []
    with closing(
        Catalog(password=(ROOT / ".secrets/platform/runtime/om_publish").read_bytes(), base=base)
    ) as catalog:
        for area, key, task in assets:
            entity = catalog.entity("tables", key, fields="owners,tags")
            if (
                entity.get("deleted")
                or entity["fullyQualifiedName"] != key
                or not entity.get("columns")
            ):
                raise ValueError("Entidad ausente o incompleta en " + key)
            contract = catalog.get(
                "dataContracts/entity", entityId=entity["id"], entityType="table"
            )
            data.append(
                dict(
                    area=area,
                    name=key,
                    id=entity["id"],
                    columns=len(entity["columns"]),
                    contract=contract["id"],
                    task=task,
                )
            )
    result = record("governance-inventory", dict(status="PASS", rows=data))
    report = [
        "# Lectura del catálogo de gobierno",
        "",
        "El control verificó las once áreas del README, la existencia de sus tareas en el grafo y la lectura de cada tabla y de su contrato. Las áreas pueden compartir un activo. Este resultado cubre las referencias documentales y la API. La autorización humana y la certificación formal de cada contrato requieren comprobaciones independientes.",
        "",
        f"[Registro local](../../{result.relative_to(ROOT)})",
        "",
        "| Área | Tabla | Columnas | Contrato | Tarea |",
        "|---|---|---:|---|---|",
    ]
    for item in data:
        report.append(
            f"| {item['area']} | {item['name']} | {item['columns']} | [{item['contract']}]({base}dataContracts/{item['contract']}) | {item['task']} |"
        )
    (folder / "gobierno.md").write_text("\n".join(report) + "\n")
    print(result.relative_to(ROOT), len(data), "áreas")


if __name__ == "__main__":
    main()
