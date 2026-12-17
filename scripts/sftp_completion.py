"""Evidencia del consumidor que publicó el lote de la ruta híbrida."""

from urllib.parse import quote


def committed(api, dag, row):
    if row["run_type"] not in {"scheduled", "asset_triggered"} or row["state"] != "success":
        return False
    run = quote(row["dag_run_id"], safe="")
    path = f"/{dag}/dagRuns/{run}/taskInstances"
    prefix = "publish." if dag == "settlements_ingestion" else ""
    missing = {prefix + "commit_bronze", prefix + "emit_asset"}
    offset = 0
    while missing:
        page = api.request("GET", path, params={"limit": 100, "offset": offset})
        tasks = page["task_instances"]
        missing.difference_update(t["task_id"] for t in tasks if t["state"] == "success")
        offset += len(tasks)
        if offset >= page["total_entries"] or not tasks:
            break
    return not missing
