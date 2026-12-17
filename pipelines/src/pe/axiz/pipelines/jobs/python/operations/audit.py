"""Correlación del estado terminal con la auditoría pública del DAG de Airflow."""

import json
from datetime import datetime, timedelta

import httpx

TERMINAL = {"success", "failed"}
TIMESTAMP_TOLERANCE = timedelta(seconds=5)


def attach(api, inventory):
    terminal = {
        (dag, run["dag_run_id"]): run
        for dag, metadata in inventory.items()
        for run in metadata["history"]
        if run["state"] in TERMINAL and run["end_date"]
    }
    if not terminal:
        return
    cut = min(datetime.fromisoformat(item["end_date"]) for item in terminal.values())
    try:
        report = (
            api.get(
                "/api/v2/eventLogs",
                params={
                    "event": "patch_dag_run",
                    "after": (cut - TIMESTAMP_TOLERANCE).isoformat(),
                    "order_by": "-when",
                    "limit": 100,
                },
            )
            .raise_for_status()
            .json()
        )
        for event in report["event_logs"]:
            item = terminal.get((event["dag_id"], event["run_id"]))
            if not item or "airflow_audit" in item or event["event"] != "patch_dag_run":
                continue
            extra = json.loads(event["extra"] or "{}")
            if not isinstance(extra, dict) or extra.get("state") != item["state"]:
                continue
            when = datetime.fromisoformat(event["when"])
            if abs(when - datetime.fromisoformat(item["end_date"])) <= TIMESTAMP_TOLERANCE:
                item["airflow_audit"] = dict(
                    event=event["event"],
                    event_log_id=event["event_log_id"],
                    when=when.isoformat(),
                )
        complete = report["total_entries"] == len(report["event_logs"])
    except (httpx.HTTPError, ValueError, TypeError, KeyError):
        complete = False
    if not complete:
        for dag in {key[0] for key in terminal}:
            inventory[dag]["issues"].append("STATE_AUDIT_INCOMPLETE")
