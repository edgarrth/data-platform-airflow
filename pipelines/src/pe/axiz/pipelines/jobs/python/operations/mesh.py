"""O01. Observaciones de la API pública y alertas idempotentes por ejecución."""

from datetime import UTC, datetime, timedelta
from pathlib import Path
from urllib.parse import quote
from uuid import NAMESPACE_URL, uuid5

import httpx

from .maintenance import record

API = "http://airflow-api-server:8080"
PUBLIC = "http://127.0.0.1:8080"


def collect():
    with httpx.Client(base_url=API, trust_env=False, timeout=8) as api:
        auth = api.post(
            "/auth/token",
            json=dict(
                username="observer",
                password=Path("/run/secrets/airflow_observer").read_text().strip(),
            ),
        ).raise_for_status()
        api.headers["Authorization"] = "Bearer " + auth.json()["access_token"]
        dags = api.get("/api/v2/dags", params={"limit": 100}).raise_for_status().json()
        if dags["total_entries"] > len(dags["dags"]):
            raise ValueError("Inventario de DAGs parcial")
        for row in dags["dags"]:
            dag = row["dag_id"]
            tags = {t["name"] for t in row["tags"]}
            mesh = next((t for t in sorted(tags) if t.startswith("mesh_")), "mesh_operations")
            path = "/api/v2/dags/" + quote(dag, safe="") + "/dagRuns"
            page = (
                api.get(path, params={"limit": 5, "order_by": "-start_date"})
                .raise_for_status()
                .json()
            )
            for item in page["dag_runs"]:
                run = item["dag_run_id"]
                url = f"{PUBLIC}/dags/{quote(dag, safe='')}/runs/{quote(run, safe='')}"
                yield (
                    dag,
                    run,
                    mesh,
                    item["run_type"],
                    item.get("run_after"),
                    item.get("start_date"),
                    item.get("end_date"),
                    item["state"],
                    url,
                )


def observe(db, run):
    rows = list(collect())
    if not rows:
        raise ValueError("API sin ejecuciones observables")
    now = datetime.now(UTC)
    failures = late = 0
    with db.transaction():
        for row in rows:
            dag, key, _, _, _, start, _, state, url = row
            db.execute(
                """INSERT INTO control.mesh_run(dag_id,run_id,mesh,run_type,scheduled_at,started_at,finished_at,state,url)
             VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s)
             ON CONFLICT(dag_id,run_id) DO UPDATE SET started_at=excluded.started_at,finished_at=excluded.finished_at,
             state=excluded.state,observed_at=clock_timestamp()""",
                row,
            )
            reason = None
            if state == "failed":
                failures += 1
                reason = "FAILED"
            elif (
                state == "running"
                and start
                and now - datetime.fromisoformat(start) > timedelta(minutes=30)
            ):
                late += 1
                reason = "LONG_RUNNING"
            if reason:
                event = uuid5(NAMESPACE_URL, url + "#" + reason)
                db.execute(
                    """INSERT INTO control.alert_event(event_id,dag_id,run_id,reason)
                 VALUES(%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
                    (event, dag, key, reason),
                )
                print(reason, dag, key, url)
            if state == "success":
                db.execute(
                    """UPDATE control.alert_event SET resolved_at=clock_timestamp()
                 WHERE dag_id=%s AND run_id=%s AND resolved_at IS NULL""",
                    (dag, key),
                )
        result = dict(
            runs=len(rows),
            observed_dags=len({r[0] for r in rows}),
            failures=failures,
            long_running=late,
        )
        return record(db, "O01", run, result)
