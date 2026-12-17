"""Observa intentos por ejecución mediante la API pública de Airflow."""

import json
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from urllib.parse import quote

import httpx

FIELDS = ("task_id", "map_index", "try_number", "state", "start_date", "end_date")
PAGE_SIZE = 100
CALLBACK_GRACE = timedelta(seconds=30)
AUDIT_GRACE = timedelta(seconds=5)
OBSERVATION_ERRORS = (httpx.HTTPError, ValueError, TypeError, KeyError)


def path(dag, run):
    return "/api/v2/dags/{}/dagRuns/{}".format(quote(dag, safe=""), quote(run, safe=""))


def list_tasks(api, pair, deadline):
    observed = {}
    try:
        for page in range(8):
            if time.monotonic() >= deadline:
                break
            response = (
                api.get(
                    path(*pair) + "/taskInstances",
                    params=dict(limit=PAGE_SIZE, offset=page * PAGE_SIZE, order_by="id"),
                    timeout=2,
                )
                .raise_for_status()
                .json()
            )
            rows = response["task_instances"]
            for task in rows:
                if (task["dag_id"], task["dag_run_id"]) != pair:
                    raise ValueError("Instancia de otra ejecución")
                identity = task["task_id"], task["map_index"]
                observed[identity] = {field: task[field] for field in FIELDS}
            if len(observed) >= response["total_entries"]:
                return observed, True
            if not rows:
                break
    except OBSERVATION_ERRORS:
        pass
    return observed, False


def attach(api, inventory, pending=()):
    pending_runs = {(row[0], row[1]) for row in pending}
    runs = {
        (dag, row["dag_run_id"]): row
        for dag, metadata in inventory.items()
        for index, row in enumerate(metadata["history"])
        if index < 2 or (dag, row["dag_run_id"]) in pending_runs
    }
    if not runs:
        return
    ordered = sorted(runs, key=lambda key: (key not in pending_runs, key))
    deadline = time.monotonic() + 12
    current = {}
    with ThreadPoolExecutor(max_workers=6) as workers:
        observations = workers.map(lambda key: list_tasks(api, key, deadline), ordered)
        for key, (tasks, complete) in zip(ordered, observations, strict=True):
            runs[key]["tasks"] = [task for _, task in sorted(tasks.items())]
            runs[key]["task_observation_complete"] = complete
            current.update({(*key, *position): task for position, task in tasks.items()})
            if not complete and "TASK_HISTORY_INCOMPLETE" not in inventory[key[0]]["issues"]:
                inventory[key[0]]["issues"].append("TASK_HISTORY_INCOMPLETE")
    attach_attempt_history(api, runs, current, pending)
    audit_runs = {
        key: item
        for key, item in runs.items()
        if key in pending_runs or any(task["state"] == "failed" for task in item["tasks"])
    }
    deadline = time.monotonic() + 5
    with ThreadPoolExecutor(max_workers=4) as workers:
        # Cada consulta conserva su pareja de ejecución y su propio estado de auditoría.
        list(
            workers.map(lambda pair: attach_manual_states(api, *pair, deadline), audit_runs.items())
        )


def attach_attempt_history(api, runs, current, pending):
    requested = set()
    for dag, run, task, mapped, attempt in pending:
        if not task or (dag, run) not in runs:
            continue
        observed = current.get((dag, run, task, mapped))
        if (observed and observed["try_number"] <= attempt) or (
            dag,
            run,
            task,
            mapped,
            attempt,
        ) in requested:
            continue
        if len(requested) >= 4:
            break
        requested.add((dag, run, task, mapped, attempt))
        prefix = path(dag, run) + "/taskInstances/" + quote(task, safe="")
        suffix = f"/{mapped}" if mapped >= 0 else ""
        try:
            if observed is None:
                item = api.get(f"{prefix}{suffix}", timeout=2).raise_for_status().json()
                if (item["dag_id"], item["dag_run_id"], item["task_id"], item["map_index"]) != (
                    dag,
                    run,
                    task,
                    mapped,
                ):
                    raise ValueError("Instancia de otra ejecución")
                observed = {field: item[field] for field in FIELDS}
                current[(dag, run, task, mapped)] = observed
                runs[(dag, run)]["tasks"].append(observed)
                if observed["try_number"] <= attempt:
                    continue
            item = api.get(f"{prefix}{suffix}/tries/{attempt}", timeout=2).raise_for_status().json()
            if (
                item["dag_id"],
                item["dag_run_id"],
                item["task_id"],
                item["map_index"],
                item["try_number"],
            ) != (dag, run, task, mapped, attempt):
                raise ValueError("Intento de otra instancia")
            runs[(dag, run)].setdefault("task_attempts", []).append(
                {field: item[field] for field in FIELDS}
            )
        except OBSERVATION_ERRORS:
            continue


def attach_manual_states(api, key, item, deadline):
    terminal = defaultdict(list)
    for task in [*item.get("task_attempts", ()), *item["tasks"]]:
        if task["state"] in ("success", "failed") and task["end_date"]:
            terminal[(task["task_id"], task["map_index"])].append(task)
    if not terminal:
        return
    cut = min(
        datetime.fromisoformat(task["end_date"])
        for attempts in terminal.values()
        for task in attempts
    )
    try:
        for page in range(3):
            if time.monotonic() >= deadline:
                break
            report = (
                api.get(
                    "/api/v2/eventLogs",
                    params=dict(
                        dag_id=key[0],
                        run_id=key[1],
                        event="patch_task_instance",
                        after=(cut - AUDIT_GRACE).isoformat(),
                        limit=100,
                        offset=page * 100,
                        order_by="-when",
                    ),
                    timeout=2,
                )
                .raise_for_status()
                .json()
            )
            for event in report["event_logs"]:
                if (event["dag_id"], event["run_id"]) != key:
                    continue
                mapped = event["map_index"] if event["map_index"] is not None else -1
                when = datetime.fromisoformat(event["when"])
                directive = json.loads(event["extra"] or "{}")
                for task in terminal.get((event["task_id"], mapped), ()):
                    if (
                        isinstance(directive, dict)
                        and directive.get("new_state") == task["state"]
                        and abs(when - datetime.fromisoformat(task["end_date"])) <= AUDIT_GRACE
                    ):
                        task.setdefault(
                            "airflow_audit",
                            dict(
                                event=event["event"],
                                event_log_id=event["event_log_id"],
                                when=when.isoformat(),
                            ),
                        )
            if page * 100 + len(report["event_logs"]) >= report["total_entries"]:
                item["task_audit_complete"] = True
                return
    except OBSERVATION_ERRORS:
        pass
    item["task_audit_complete"] = False


def terminal_failures(item, now):
    for task in item.get("tasks", ()):
        if task["state"] == "failed" and task["end_date"]:
            end = datetime.fromisoformat(task["end_date"])
            if now - end >= CALLBACK_GRACE:
                yield task, end
