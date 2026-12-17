"""Evidencia de paralelismo y commit Bronze de P06."""

import json
import re
import subprocess
from datetime import datetime
from itertools import combinations
from urllib.parse import quote
from uuid import UUID

import httpx

from scripts.evidence import ROOT, record
from scripts.pool_usage import pages
from scripts.status import COMPOSE

DAG = "master_data_ingestion"
URI = "bronze.master_data"
EXTRACTS = ("extract.cards", "extract.customers", "extract.merchants", "extract.terminals")
QUERY = """
BEGIN READ ONLY;
SELECT json_build_object(
 'batch_id',b.batch_id,'rows',b.output_count,'manifest',b.manifest_uri,
 'manifest_sha256',encode(p.manifest_sha256,'hex'))
FROM control.data_batch b JOIN control.data_publication p USING(batch_id)
WHERE b.batch_id=:'batch' AND p.dataset='master_data' AND p.target_type='BRONZE'
AND b.state='COMMITTED' AND p.status='COMMITTED' AND p.target_ref=b.manifest_uri;
ROLLBACK;
"""


def task_value(api, path, task):
    value = api.get(f"{path}/{task}/xcomEntries/return_value").raise_for_status().json()["value"]
    if not isinstance(value, str):
        return value
    try:
        return json.loads(value)
    except json.JSONDecodeError:
        return value


def overlap(tasks):
    spans = {
        name: tuple(datetime.fromisoformat(tasks[name][key]) for key in ("start_date", "end_date"))
        for name in EXTRACTS
    }
    overlaps = []
    for a, b in combinations(EXTRACTS, 2):
        begin = max(spans[a][0], spans[b][0])
        end = min(spans[a][1], spans[b][1])
        if begin < end:
            overlaps.append(dict(tasks=[a, b], seconds=(end - begin).total_seconds()))
    return overlaps, max(end for _, end in spans.values())


def find_execution(api, *, scheduled_after=None):
    path = f"/api/v2/dags/{DAG}/dagRuns"
    asset = next((a for a in pages(api, "/api/v2/assets", "assets") if a["uri"] == URI), None)
    if not asset:
        raise ValueError("Falta el Asset de maestros")
    events = (
        api.get("/api/v2/assets/events", params={"asset_id": asset["id"], "limit": 100})
        .raise_for_status()
        .json()["asset_events"]
    )
    terminal = ("validate.collect_manifests", "validate.check_raw_integrity", "publish.emit_asset")
    for run in pages(api, path, "dag_runs"):
        if run["state"] != "success" or (
            scheduled_after is not None
            and (
                run["run_type"] != "scheduled"
                or not run["start_date"]
                or datetime.fromisoformat(run["start_date"]) < scheduled_after
            )
        ):
            continue
        run_id = run["dag_run_id"]
        task_path = f"{path}/{quote(run_id, safe='')}/taskInstances"
        tasks = {row["task_id"]: row for row in pages(api, task_path, "task_instances")}
        if not all(
            tasks.get(name, {}).get("state") == "success" for name in (*EXTRACTS, *terminal)
        ):
            continue
        simultaneous, finished = overlap(tasks)
        collect = datetime.fromisoformat(tasks[terminal[0]]["start_date"])
        matches = [
            row
            for row in events
            if row["asset_id"] == asset["id"]
            and row["source_run_id"] == run_id
            and row["source_task_id"] == terminal[-1]
        ]
        if not simultaneous or finished > collect or len(matches) != 1:
            continue
        batch = str(UUID(task_value(api, task_path, terminal[-1])))
        receipt = task_value(api, task_path, "publish.commit_manifests_and_cursors")
        manifests = task_value(api, task_path, terminal[0])
        if (
            receipt["batch_id"] != batch
            or receipt["count"] <= 0
            or len(manifests) != len(EXTRACTS)
            or len({entry["key"] for entry in manifests}) != len(EXTRACTS)
            or not all(re.fullmatch("[0-9a-f]{64}", entry["sha256"]) for entry in manifests)
        ):
            raise ValueError("Manifiestos o acuse de maestros incompatibles")
        return dict(
            run_id=run_id,
            overlap=simultaneous,
            fan_in=collect.isoformat(),
            asset_uri=URI,
            event_id=matches[0]["id"],
            batch_id=batch,
            rows=receipt["count"],
            manifest_digests=[entry["sha256"] for entry in manifests],
        )
    raise LookupError("Sin ejecución de P06 con fan-in, solapamiento y Asset verificables")


def publication(batch):
    result = subprocess.check_output(
        [
            *COMPOSE,
            "exec",
            "-T",
            "postgres-platform",
            "psql",
            "-XAtq",
            "-v",
            "ON_ERROR_STOP=1",
            "-v",
            f"batch={batch}",
            "-U",
            "ingest",
            "-d",
            "platform_control",
        ],
        cwd=ROOT,
        input=QUERY,
        timeout=20,
        text=True,
    ).splitlines()
    if len(result) != 1:
        raise ValueError("No existe un commit Bronze único")
    return json.loads(result[0])


def main():
    password = (ROOT / ".secrets/platform/airflow/airflow_observer").read_text().strip()
    with httpx.Client(base_url="http://127.0.0.1:8080", trust_env=False, timeout=20) as api:
        auth = api.post(
            "/auth/token", json=dict(username="observer", password=password)
        ).raise_for_status()
        api.headers["Authorization"] = "Bearer " + auth.json()["access_token"]
        info = find_execution(api)
    commit = publication(info["batch_id"])
    if commit["rows"] != info["rows"] or not re.fullmatch(
        "[0-9a-f]{64}", commit["manifest_sha256"]
    ):
        raise ValueError("La ejecución no corresponde al commit Bronze")
    print(record("master-parallelism", dict(**info, commit=commit)).relative_to(ROOT))


if __name__ == "__main__":
    main()
