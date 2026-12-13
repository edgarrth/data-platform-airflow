"""Compara la matriz DAMA del README con el catálogo local y las tareas observadas."""

import re
from contextlib import closing

from pe.axiz.pipelines.jobs.python.governance.catalog import Catalog

from scripts.evidence import ROOT, record


def main():
    heading = "## Gobierno de datos: alineamiento con DAMA-DMBOK y OpenMetadata"
    doc = (ROOT / "README.md").read_text().split(heading)[1].split("\n## ")[0]
    lines = [s.strip("|").split("|") for s in doc.splitlines() if s.startswith("| ")][1:]
    folder = ROOT / ".validation/implementacion-v2.13"
    graph = (folder / "grafo.md").read_text()
    expected = {
        s.split("|")[1].strip()
        for s in (ROOT / ".validation/definitions/diseno-tecnicov2.13.md")
        .read_text()
        .split("### 9.8 ")[1]
        .split("### 9.9 ")[0]
        .splitlines()
        if s.startswith("| ")
    }
    expected.remove("Área DAMA-DMBOK")
    if len(lines) != 11 or {row[0].strip() for row in lines} != expected:
        raise ValueError("Matriz DAMA incompleta")
    base = "http://127.0.0.1:8585/api/v1/"
    data = []
    with closing(
        Catalog(password=(ROOT / ".secrets/platform/runtime/om_publish").read_bytes(), base=base)
    ) as catalog:
        for row in lines:
            area, om, control, test, link = [col.strip() for col in row]
            key = link.split("/tables/name/")[1].split(")")[0]
            code, task = re.findall(r"(G0[1-4]) `([a-z_]+)`", test)[0]
            block = graph.split("## " + code + " ")[1].split("\n## ")[0]
            if not (
                om
                and control
                and "AT-" in test
                and "/table/" + key + ")" in link
                and f"`{task}`" in block
            ):
                raise ValueError("Sin referencias suficientes en " + area)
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
                    task=code + "/" + task,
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
