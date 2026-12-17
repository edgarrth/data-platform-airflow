"""Uso de slots del recorrido G6 por API. No sustituye la hora de carga de AT-28."""

import json
from collections import Counter, defaultdict
from dataclasses import asdict
from datetime import UTC, datetime
from itertools import pairwise
from math import ceil
from urllib.parse import quote

from pe.axiz.data_engineering.observability.capacity import (
    SlotUse,
    max_observation_gap,
    measure_pool,
)

from scripts.evidence import ROOT, record

DISCOVERY = "sftp_arrival_discovery"
ROUTES = ("settlements", "fees", "adjustments")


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


def task_instances(api, *, include_retries=False):
    for dag in pages(api, "/api/v2/dags", "dags"):
        path = "/api/v2/dags/" + quote(dag["dag_id"], safe="") + "/dagRuns"
        for run in pages(api, path, "dag_runs"):
            tasks = path + "/" + quote(run["dag_run_id"], safe="") + "/taskInstances"
            for row in pages(api, tasks, "task_instances"):
                attempts = [row]
                if include_retries and row["try_number"] > 1:
                    endpoint = tasks + "/" + quote(row["task_id"], safe="")
                    if row["map_index"] >= 0:
                        endpoint += f"/{row['map_index']}"
                    attempts = (
                        api.get(endpoint + "/tries").raise_for_status().json()["task_instances"]
                    )
                    if not attempts or attempts[-1]["try_number"] != row["try_number"]:
                        raise ValueError("El historial de intentos de Airflow está incompleto")
                for attempt in attempts:
                    yield {
                        k: attempt[k]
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
                    } | {"run_type": run["run_type"], "run_after": run.get("run_after")}


def observed_routes(api, tasks):
    for task in tasks:
        if (
            task["dag_id"] != DISCOVERY
            or task["task_id"] != "observe_and_claim"
            or not task["start_date"]
        ):
            continue
        run = quote(task["dag_run_id"], safe="")
        base = f"/api/v2/dags/{DISCOVERY}/dagRuns/{run}/taskInstances/observe_and_claim"
        for route in ROUTES:
            response = api.get(f"{base}/xcomEntries/observed_{route}")
            if response.status_code == 404:
                continue
            value = response.raise_for_status().json()["value"]
            payload = json.loads(value) if isinstance(value, str) else value
            finished = datetime.fromisoformat(payload["observed_at"])
            start = datetime.fromisoformat(task["start_date"])
            if finished.tzinfo is None or finished < start:
                raise ValueError("Observación SFTP fuera de su ejecución")
            if task["end_date"] and finished > datetime.fromisoformat(task["end_date"]):
                raise ValueError("Observación SFTP posterior a la tarea")
            due = task["run_after"] if task["run_type"] == "scheduled" else None
            yield dict(route=route, run=task["dag_run_id"], observed=finished.isoformat(), due=due)


def route_summary(observations, begin, end):
    report = {}
    for route in ROUTES:
        rows = [row for row in observations if row["route"] == route]
        stamps = sorted({datetime.fromisoformat(row["observed"]).timestamp() for row in rows})
        delays = sorted(
            datetime.fromisoformat(row["observed"]).timestamp()
            - datetime.fromisoformat(row["due"]).timestamp()
            for row in rows
            if row["due"] and begin <= datetime.fromisoformat(row["observed"]).timestamp() < end
        )
        if delays and delays[0] < 0:
            raise ValueError("Observación anterior al sondeo programado")
        bracketed = bool(stamps and stamps[0] <= begin and stamps[-1] >= end)
        gap = max_observation_gap(stamps, begin, end) if bracketed else None
        report[route] = dict(
            count=len(stamps),
            bracketed=bracketed,
            maximum_gap_seconds=gap,
            within_gap_budget=gap < 150 if gap is not None else None,
            p95_delay_seconds=delays[ceil(len(delays) * 0.95) - 1] if delays else None,
            p99_delay_seconds=delays[ceil(len(delays) * 0.99) - 1] if delays else None,
            maximum_delay_seconds=max(delays) if delays else None,
        )
    return report


def observation_interval(observations):
    scheduled = [row for row in observations if row["due"]]
    times = {
        route: [
            datetime.fromisoformat(row["observed"]).timestamp()
            for row in scheduled
            if row["route"] == route
        ]
        for route in ROUTES
    }
    if not all(times.values()):
        return None
    begin = max(map(min, times.values()))
    end = min(map(max, times.values()))
    if begin >= end:
        return None
    return dict(
        begin=datetime.fromtimestamp(begin, UTC).isoformat(),
        end=datetime.fromtimestamp(end, UTC).isoformat(),
        seconds=end - begin,
        routes=route_summary(scheduled, begin, end),
    )


def queue_series(tasks, pools, begin, end, *, include_retries=False):
    """Reconstruye pendientes por minuto con las marcas devueltas por Airflow."""
    seen = defaultdict(list)
    for row in tasks:
        if (
            row["pool"] not in pools
            or not row["scheduled_when"]
            or (row["try_number"] > 1 and not include_retries)
            or row["state"] in {"removed", "upstream_failed"}
        ):
            continue
        ready, started, finished = (
            datetime.fromisoformat(row[field]).timestamp() if row[field] else None
            for field in ("scheduled_when", "start_date", "end_date")
        )
        admission = started or finished
        if admission is not None and admission < ready:
            continue
        seen[row["pool"]].append((ready, admission, finished))
    series = []
    left = begin
    while left < end:
        right = min(left + 60, end)
        for pool in pools:
            batch = seen[pool]
            pending = [
                ready for ready, started, _ in batch if ready <= right < (started or float("inf"))
            ]
            series.append(
                dict(
                    from_utc=datetime.fromtimestamp(left, UTC).isoformat(),
                    to_utc=datetime.fromtimestamp(right, UTC).isoformat(),
                    pool=pool,
                    arrivals=sum(left < ready <= right for ready, _, _ in batch),
                    completions=sum(
                        left < done <= right for _, _, done in batch if done is not None
                    ),
                    depth=len(pending),
                    oldest_pending_seconds=right - min(pending) if pending else None,
                )
            )
        left = right
    return series


def concurrency(proof, graph):
    """AT-86. Contrasta espera de dos tareas Spark y solapamiento ligero."""
    pools = proof["pools"]
    if (
        pools.get("heavy_compute", {}).get("slots") != 1
        or pools["heavy_compute"].get("peak") != 1
        or pools.get("light_io", {}).get("slots") != 2
        or pools["light_io"].get("peak") != 2
    ):
        return False
    spark = {
        (dag["dag"], task)
        for dag in graph["dags"].values()
        for task, definition in dag["tasks"].items()
        if definition["queue"] == "spark" and definition["pool"] == "heavy_compute"
    }
    jobs = []
    light = []
    for task in proof["instances"]:
        if (
            task["state"] != "success"
            or task["pool_slots"] != 1
            or task["try_number"] != 1
            or not all(task[field] for field in ("scheduled_when", "start_date", "end_date"))
        ):
            continue
        ready, start, end = (
            datetime.fromisoformat(task[field])
            for field in ("scheduled_when", "start_date", "end_date")
        )
        if not ready <= start < end:
            continue
        if task["pool"] == "light_io":
            light.append(SlotUse(ready.timestamp(), start.timestamp(), end.timestamp()))
        if task["pool"] == "heavy_compute" and (task["dag_id"], task["task_id"]) in spark:
            jobs.append((start, end, ready))
    ordered = sorted(jobs)
    for (first_start, first_end, _), (second_start, _, second_ready) in pairwise(ordered):
        begin = max(first_start, second_ready).timestamp()
        end = first_end.timestamp()
        if begin >= end or first_end > second_start:
            continue
        try:
            if measure_pool(light, begin, end, 2).peak == 2:
                return True
        except ValueError:
            continue
    return False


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
        observations = list(observed_routes(api, tasks))
    pools = json.loads((ROOT / "infrastructure/config/airflow/pools.json").read_text())
    proof = summary(tasks, pools)
    begin, end = proof["begin"], proof["end"]
    print(
        record(
            "pool-usage",
            dict(
                **proof,
                instances=tasks,
                sftp_observations=observations,
                routes=route_summary(observations, begin, end),
                scheduled_observation_interval=observation_interval(observations),
                queue=queue_series(tasks, pools, begin, end),
            ),
        ).relative_to(ROOT)
    )


if __name__ == "__main__":
    main()
