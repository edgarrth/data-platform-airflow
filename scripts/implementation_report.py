"""Informe reproducible de la API pública de Airflow, sin credenciales ni XCom."""

import json
from datetime import UTC, datetime
from urllib.parse import quote

import httpx
import yaml

from scripts.evidence import ROOT, record


def inspect(api, dag):
    path = "/api/v2/dags/" + quote(dag, safe="") + "/dagRuns"
    rows = (
        api.get(path, params={"limit": 15, "order_by": "-start_date"})
        .raise_for_status()
        .json()["dag_runs"]
    )
    latest = next((row for row in rows if row.get("start_date")), None)
    if not latest:
        return {"state": "SIN EJECUCIÓN"}
    key = latest["dag_run_id"]
    tasks = (
        api.get(path + "/" + quote(key, safe="") + "/taskInstances", params={"limit": 100})
        .raise_for_status()
        .json()
    )
    counts = {}
    if len(tasks["task_instances"]) != tasks["total_entries"]:
        raise ValueError(f"Listado incompleto de tareas en {dag}")
    for ti in tasks["task_instances"]:
        state = ti.get("state") or "pending"
        counts[state] = counts.get(state, 0) + 1
    return dict(
        task_states=[
            {"task": t["task_id"], "index": t.get("map_index"), "state": t["state"]}
            for t in tasks["task_instances"]
        ],
        state=latest["state"],
        run_id=key,
        started=latest["start_date"],
        run_type=latest["run_type"],
        tasks=counts,
        total=tasks["total_entries"],
    )


def main():
    expected = yaml.safe_load((ROOT / "pipelines/config/processing_registry.yaml").read_text())[
        "dags"
    ]
    with httpx.Client(base_url="http://127.0.0.1:8080", trust_env=False, timeout=30) as api:
        password = (ROOT / ".secrets/platform/airflow/airflow_observer").read_text().strip()
        result = api.post(
            "/auth/token", json={"username": "observer", "password": password}
        ).raise_for_status()
        api.headers["Authorization"] = "Bearer " + result.json()["access_token"]
        inventory = api.get("/api/v2/dags", params={"limit": 100}).raise_for_status().json()
        if inventory["total_entries"] != len(inventory["dags"]):
            raise ValueError("Inventario de DAGs truncado")
        seen = {
            item["dag_id"]: sorted(tag["name"] for tag in item["tags"])
            for item in inventory["dags"]
        }
        rows = []
        for spec in expected:
            name = spec["dag_id"]
            row = inspect(api, name) if name in seen else {"state": "AUSENTE"}
            tags = seen.get(name, [])
            required = [spec["id"], "domain:" + spec["domain"], *spec["mesh"]]
            for field, prefix in (
                ("engine", "engine"),
                ("processing_mode", "mode"),
                ("trigger_type", "trigger"),
                ("layer", "layer"),
            ):
                required.extend(prefix + ":" + v for v in spec[field])
            rows.append(
                dict(
                    code=spec["id"],
                    name=name,
                    tags=tags,
                    missing_tags=sorted(set(required) - set(tags)),
                    **row,
                )
            )
    present = sum(row["name"] in seen for row in rows)
    successes = sum(row["state"] == "success" for row in rows)
    tagged = sum(not row["missing_tags"] for row in rows)
    extras = sorted(set(seen) - {r["name"] for r in rows})
    result = record(
        "inventory",
        dict(
            status="COMPLETE"
            if present == tagged == len(expected) and not extras
            else "INCOMPLETE",
            tagged=tagged,
            extras=extras,
            expected=len(expected),
            registered=present,
            successful=successes,
            dags=rows,
        ),
    )
    folder = ROOT / ".validation/implementacion-v2.13"
    folder.mkdir(parents=True, exist_ok=True)
    lines = [
        "# Ejecuciones de Airflow y alcance de la prueba",
        "",
        f"Consulta de la API pública con el rol Viewer el {datetime.now(UTC):%Y-%m-%d %H:%M UTC}.",
        f"El catálogo contiene {present} de los {len(expected)} DAG previstos. La última ejecución iniciada terminó en éxito en {successes} DAG.",
        "",
        f"Se comprobaron las etiquetas de modo, motor, capa, dominio, malla y disparador en {tagged} DAG. Hay {len(extras)} DAG ajenos al registro.",
        "",
        "El estado corresponde al DagRun. Una rama omitida, una simulación o una ejecución anterior al último cambio pueden aparecer en un DagRun exitoso. Las pruebas AT y FT requieren evidencia adicional.",
        "",
        f"El [informe local](../../{result.relative_to(ROOT)}) conserva los identificadores y los recuentos de tareas. El repositorio excluye los artefactos de ejecución.",
        "",
        "| Código | DAG | Último estado | Origen | Tareas exitosas | Omitidas | Total |",
        "|---|---|---|---|---:|---:|---:|",
    ]
    for row in rows:
        tasks = row.get("tasks", {})
        lines.append(
            f"| {row['code']} | [{row['name']}](http://127.0.0.1:8080/dags/{row['name']}) | {row['state']} | {row.get('run_type', '—')} | {tasks.get('success', 0)} | {tasks.get('skipped', 0)} | {row.get('total', 0)} |"
        )
    (folder / "ejecuciones.md").write_text("\n".join(lines) + "\n")
    print(
        json.dumps(
            dict(
                expected=len(expected),
                registered=present,
                successes=successes,
                tagged=tagged,
                extras=extras,
                missing=[r["code"] for r in rows if r["name"] not in seen],
            )
        )
    )


if __name__ == "__main__":
    main()
