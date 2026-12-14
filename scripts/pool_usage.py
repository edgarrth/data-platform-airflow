"""Uso de slots del recorrido G6 por API. No sustituye la hora de carga de AT-28."""

import json
from collections import Counter, defaultdict
from dataclasses import asdict
from datetime import datetime
from urllib.parse import quote

from pe.axiz.data_engineering.observability.capacity import SlotUse, measure_pool

from scripts.evidence import ROOT, record


def pages(api, path, key):
    offset = 0
    while True:
        response = api.get(path, params={"limit": 100, "offset": offset}).raise_for_status().json()
        entries = response[key]
        yield from entries
        offset += len(entries)
        if offset >= response["total_entries"]:
            break
        if not entries:
            raise ValueError("Paginación incompleta")


def task_instances(api):
    for dag in pages(api, "/api/v2/dags", "dags"):
        path = "/api/v2/dags/" + quote(dag["dag_id"], safe="") + "/dagRuns"
        for run in pages(api, path, "dag_runs"):
            tasks = path + "/" + quote(run["dag_run_id"], safe="") + "/taskInstances"
            for row in pages(api, tasks, "task_instances"):
                yield {
                    k: row[k]
                    for k in (
                        "dag_id",
                        "dag_run_id",
                        "task_id",
                        "map_index",
                        "try_number",
                        "state",
                        "pool",
                        "pool_slots",
                        "scheduled_when",
                        "queued_when",
                        "start_date",
                        "end_date",
                    )
                }


def summary(rows, pools):
    uses = defaultdict(list)
    omitted = Counter()
    for row in rows:
        stamps = [row[k] for k in ("scheduled_when", "queued_when", "start_date", "end_date")]
        if row["state"] not in {"success", "skipped", "failed"} or not all(stamps):
            omitted["incomplete"] += 1
            continue
        if row["try_number"] != 1 or row["pool_slots"] != 1:
            omitted["retry_or_multiple_slots"] += 1
            continue
        ready, queued, start, end = [datetime.fromisoformat(s).timestamp() for s in stamps]
        if not ready <= queued <= start < end:
            omitted["rescheduled_or_invalid_interval"] += 1
            continue
        uses[row["pool"]].append(SlotUse(ready, start, end))
    tasks = [u for batch in uses.values() for u in batch]
    if not tasks:
        raise ValueError("Sin intervalos observables")
    begin = min(t.start for t in tasks)
    finish = max(t.end for t in tasks)
    report = {}
    for pool, batch in uses.items():
        slots = pools[pool]["slots"]
        try:
            stats = asdict(measure_pool(batch, begin, finish, slots))
        except ValueError:
            stats = {"error": "inconsistent_slot_usage"}
        report[pool] = dict(slots=slots, tasks=len(batch), **stats)
    return dict(
        begin=begin,
        end=finish,
        seconds=finish - begin,
        pools=report,
        excluded=dict(omitted),
        scope="observed_task_intervals",
        sustained_load_certified=False,
    )


def main():
    import httpx

    password = (ROOT / ".secrets/platform/airflow/airflow_observer").read_text().strip()
    with httpx.Client(base_url="http://127.0.0.1:8080", trust_env=False, timeout=30) as api:
        result = api.post(
            "/auth/token", json=dict(username="observer", password=password)
        ).raise_for_status()
        api.headers["Authorization"] = "Bearer " + result.json()["access_token"]
        tasks = list(task_instances(api))
    pools = json.loads((ROOT / "infrastructure/config/airflow/pools.json").read_text())
    proof = summary(tasks, pools)
    print(record("pool-usage", dict(**proof, instances=tasks)).relative_to(ROOT))


if __name__ == "__main__":
    main()
