"""Comprueba el grafo publicado en Airflow sin consultar el metastore."""

import json
from graphlib import TopologicalSorter
from urllib.parse import quote

import yaml

from scripts.evidence import ROOT, record


def inspect(tasks, pools):
    by_id = {task["task_id"]: task for task in tasks}
    if not by_id or len(by_id) != len(tasks):
        raise ValueError("DAG sin tareas o con identificadores repetidos")
    graph = TopologicalSorter()
    result = {}
    for key, t in by_id.items():
        children = t["downstream_task_ids"]
        if not set(children) <= by_id.keys():
            raise ValueError(f"Referencia inexistente en {key}")
        graph.add(key)
        for child in children:
            graph.add(child, key)
        if (
            t["pool"] not in pools
            or not 0 < t["pool_slots"] <= pools[t["pool"]]["slots"]
            or not t["queue"]
            or t["execution_timeout"] is None
        ):
            raise ValueError(f"Configuración de ejecución incompleta en {key}")
        result[key] = {
            field: t[field]
            for field in (
                "pool",
                "pool_slots",
                "queue",
                "is_mapped",
                "execution_timeout",
                "retries",
                "downstream_task_ids",
            )
        }
    return {key: result[key] for key in graph.static_order()}


def main():
    import httpx

    expected = yaml.safe_load((ROOT / "pipelines/config/processing_registry.yaml").read_text())[
        "dags"
    ]
    pools = json.loads((ROOT / "infrastructure/config/airflow/pools.json").read_text())
    password = (ROOT / ".secrets/platform/airflow/airflow_observer").read_text().strip()
    graph = {}
    with httpx.Client(base_url="http://127.0.0.1:8080", trust_env=False, timeout=30) as api:
        token = (
            api.post("/auth/token", json=dict(username="observer", password=password))
            .raise_for_status()
            .json()["access_token"]
        )
        api.headers["Authorization"] = "Bearer " + token
        data = api.get("/api/v2/dags", params={"limit": 100}).raise_for_status().json()
        inventory = {d["dag_id"]: d for d in data["dags"]}
        if data["total_entries"] != len(expected) or inventory.keys() != {
            d["dag_id"] for d in expected
        }:
            raise ValueError("Inventario de DAG divergente")
        for spec in expected:
            name = spec["dag_id"]
            dag = inventory[name]
            if dag["is_stale"] or dag["has_import_errors"]:
                raise ValueError("Definición inválida en " + name)
            page = (
                api.get("/api/v2/dags/" + quote(name, safe="") + "/tasks", params={"limit": 100})
                .raise_for_status()
                .json()
            )
            if len(page["tasks"]) != page["total_entries"]:
                raise ValueError("Grafo incompleto en " + name)
            try:
                tasks = inspect(page["tasks"], pools)
            except ValueError as exc:
                raise ValueError(f"{name} {exc}") from exc
            graph[spec["id"]] = dict(
                dag=name,
                schedule=dag["timetable_summary"],
                path=dag["relative_fileloc"],
                tags=sorted(t["name"] for t in dag["tags"]),
                tasks=tasks,
            )
    total = sum(len(d["tasks"]) for d in graph.values())
    path = record("dag-graph", dict(status="PASS", dags=graph, task_count=total))
    print(len(graph), "DAG y", total, "tareas", path.relative_to(ROOT))
    lines = [
        "# Grafo de Airflow",
        "",
        f"El procesador publicó {len(graph)} DAG con {total} definiciones de tarea. Una tarea mapeada puede generar varias instancias. El orden mostrado respeta las dependencias y permite ramas en paralelo.",
        "",
    ]
    for code, d in graph.items():
        name = d["dag"]
        lines.extend(
            [
                f"## {code} [{name}](http://127.0.0.1:8080/dags/{name})",
                "",
                f"Origen [archivo](../../pipelines/dags/{d['path']}) · Calendario `{d['schedule']}`",
                "",
                ", ".join(f"`{tag}`" for tag in d["tags"]),
                "",
                "| Tarea | Cola | Pool | Mapeo | Siguientes |",
                "|---|---|---|---|---|",
            ]
        )
        for key, t in d["tasks"].items():
            lines.append(
                f"| `{key}` | {t['queue']} | {t['pool']} | {'Sí' if t['is_mapped'] else '—'} | {', '.join(t['downstream_task_ids']) or '—'} |"
            )
        lines.append("")
    dest = ROOT / ".validation/implementacion-v2.13"
    dest.mkdir(exist_ok=True, parents=True)
    (dest / "grafo.md").write_text("\n".join(lines))


if __name__ == "__main__":
    main()
