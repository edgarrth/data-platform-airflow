"""O01. Observaciones de la API pública y alertas idempotentes por ejecución."""

import json
from datetime import UTC, datetime, timedelta
from urllib.parse import quote
from uuid import NAMESPACE_URL, uuid5

import httpx
from pe.axiz.data_engineering.operations.airflow_api import reader

from .alert_outbox import enqueue
from .audit import attach
from .callbacks import EPOCH, defer_run, pending, reconcile
from .financial_expectations import DAG as FINANCIAL_DAG
from .financial_expectations import reconcile as reconcile_expectations
from .policy import EVENT_TYPES
from .reports import record
from .task_observations import attach as attach_task_observations

PUBLIC = "http://127.0.0.1:8080"
OPERATIONS = "mesh_operations_control"
RUN_FIELDS = (
    "dag_run_id",
    "run_type",
    "run_after",
    "queued_at",
    "start_date",
    "end_date",
    "state",
    "duration",
    "data_interval_start",
    "data_interval_end",
)


def run_details(dag, item):
    name, run = quote(dag, safe=""), quote(item["dag_run_id"], safe="")
    return {field: item[field] for field in RUN_FIELDS} | {
        "url": f"{PUBLIC}/dags/{name}/runs/{run}"
    }


def collect(pending_callbacks=()):
    with reader() as api:
        dags = api.get("/api/v2/dags", params={"limit": 100}).raise_for_status().json()
        if dags["total_entries"] > len(dags["dags"]):
            raise ValueError("Inventario de DAGs parcial")
        inventory = {}
        for row in dags["dags"]:
            dag = row["dag_id"]
            tags = sorted(t["name"] for t in row["tags"] if t["name"].startswith("mesh_"))
            issues = []
            if not tags:
                issues.append("MESH_MISSING")
            if row["is_stale"]:
                issues.append("STALE_DAG")
            if row["has_import_errors"]:
                issues.append("IMPORT_ERROR")
            name = quote(dag, safe="")
            path = f"/api/v2/dags/{name}/dagRuns"
            history = []
            try:
                page = (
                    api.get(path, params={"limit": 5, "order_by": "-run_after"})
                    .raise_for_status()
                    .json()
                )
                history = [run_details(dag, item) for item in page["dag_runs"]]
            except (httpx.HTTPError, ValueError, KeyError, TypeError):
                issues.append("RUN_HISTORY_UNAVAILABLE")
            if dag == FINANCIAL_DAG and not row["is_paused"]:
                for item in history:
                    run = quote(item["dag_run_id"], safe="")
                    try:
                        cut = api.get(
                            f"{path}/{run}/taskInstances/check_matching_windows/xcomEntries/return_value",
                            timeout=2,
                        )
                        if cut.status_code == 404:
                            continue
                        value = cut.raise_for_status().json()["value"]
                        item["financial_cut"] = (
                            json.loads(value) if isinstance(value, str) else value
                        )
                    except (httpx.HTTPError, ValueError, KeyError, TypeError):
                        issues.append("FINANCIAL_CUT_UNAVAILABLE")
                        break
            inventory[dag] = dict(
                meshes=tags or ["mesh_operations"],
                owners=row["owners"],
                paused=row["is_paused"],
                schedule=row["timetable_summary"],
                periodic=row["timetable_periodic"],
                next_run=row["next_dagrun_run_after"],
                url=f"{PUBLIC}/dags/{name}",
                history=history,
                issues=issues,
            )
        history_positions = {
            (dag, run["dag_run_id"])
            for dag, metadata in inventory.items()
            for run in metadata["history"]
        }
        missing = [
            (dag, run)
            for dag, run in dict.fromkeys(row[:2] for row in pending_callbacks)
            if dag in inventory and (dag, run) not in history_positions
        ][:4]
        for dag, run in missing:
            name, run_key = quote(dag, safe=""), quote(run, safe="")
            try:
                item = (
                    api.get(f"/api/v2/dags/{name}/dagRuns/{run_key}", timeout=2)
                    .raise_for_status()
                    .json()
                )
                inventory[dag]["history"].append(run_details(dag, item))
            except (httpx.HTTPError, ValueError, KeyError, TypeError):
                inventory[dag]["issues"].append("CALLBACK_RUN_UNAVAILABLE")
                inventory[dag].setdefault("unavailable_callback_runs", []).append(run)
        attach(api, inventory)
        attach_task_observations(api, inventory, pending_callbacks)
    return inventory


def previous_summary(db, run):
    row = db.execute(
        "SELECT results->'summary' FROM control.operation_report WHERE process='O01_SNAPSHOT' AND run_id=%s",
        (run,),
    ).fetchone()
    return row[0] if row else None


def late_since(item, now, minutes):
    if item["state"] not in {"queued", "running"}:
        return None
    reference = next(
        (item.get(field) for field in ("queued_at", "start_date", "run_after") if item.get(field)),
        None,
    )
    if reference is None:
        return None
    since = datetime.fromisoformat(reference)
    return since if now - since >= timedelta(minutes=minutes) else None


def observe(db, run, policy, policy_state):
    previous = previous_summary(db, run)
    if previous:
        return previous
    registered_dags = set(policy.effective)
    selected_callbacks = pending(db, registered_dags)
    inventory = collect(selected_callbacks)
    missing = sorted(registered_dags - inventory.keys())
    unknown = sorted(inventory.keys() - registered_dags)
    issues = {dag: row["issues"] for dag, row in inventory.items() if row.get("issues")}
    now = datetime.now(UTC)
    failures = late = 0
    rows = [
        (
            (
                dag,
                item["dag_run_id"],
                metadata["meshes"][0],
                item["run_type"],
                item["run_after"],
                item["start_date"],
                item["end_date"],
                item["state"],
                item["url"],
            ),
            item,
        )
        for dag, metadata in inventory.items()
        if dag in registered_dags
        for item in metadata["history"]
    ]
    with db.transaction():
        db.execute("SELECT pg_advisory_xact_lock(hashtextextended('O01:reconcile',0))")
        previous = previous_summary(db, run)
        if previous:
            return previous
        db.execute(
            """UPDATE control.airflow_callback
               SET reconciled_at=clock_timestamp(),reconciliation_run=%s,reconciliation_result='UNREGISTERED'
               WHERE reconciled_at IS NULL AND NOT dag_id=ANY(%s)""",
            (run, sorted(registered_dags)),
        )
        unavailable = {
            (dag, key)
            for dag, metadata in inventory.items()
            for key in metadata.get("unavailable_callback_runs", ())
        } | {(row[0], row[1]) for row in selected_callbacks if row[0] in missing}
        for dag, key in sorted(unavailable):
            defer_run(db, dag, key, run)
        for row, item in reversed(rows):
            audit = item.get("airflow_audit")
            dag, key, mesh, _, _, start, _, state, url = row
            settings = policy.effective[dag]
            db.execute(
                """INSERT INTO control.mesh_run(dag_id,run_id,mesh,run_type,scheduled_at,started_at,finished_at,state,url)
             VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s)
             ON CONFLICT(dag_id,run_id) DO UPDATE SET started_at=excluded.started_at,finished_at=excluded.finished_at,
             state=excluded.state,observed_at=clock_timestamp()""",
                row,
            )
            callbacks = reconcile(db, policy, dag, key, mesh, url, item, now, run)
            if callbacks:
                item["callbacks"] = callbacks
            reason = None
            deadline_start = late_since(item, now, settings["expected_finish_minutes"])
            if state == "failed":
                failures += 1
                reason = "FAILED"
                db.execute(
                    """UPDATE control.alert_event SET resolved_at=%s
                       WHERE dag_id=%s AND run_id=%s AND reason='LONG_RUNNING'
                         AND resolved_at IS NULL""",
                    (now, dag, key),
                )
            elif deadline_start is not None:
                late += 1
                reason = "LONG_RUNNING"
            if reason and settings["enabled"] and EVENT_TYPES[reason] in settings["events"]:
                anchor = deadline_start or (datetime.fromisoformat(start) if start else EPOCH)
                lifecycle = anchor.astimezone(UTC)
                event = uuid5(
                    NAMESPACE_URL,
                    url
                    + "#"
                    + reason
                    + ("@" + lifecycle.isoformat() if lifecycle != EPOCH else ""),
                )
                inserted = db.execute(
                    """INSERT INTO control.alert_event(event_id,dag_id,run_id,reason,lifecycle_at)
                       SELECT %s,%s,%s,%s,%s WHERE %s<>%s OR NOT EXISTS (
                           SELECT FROM control.alert_event WHERE dag_id=%s AND resolved_at IS NULL
                       ) ON CONFLICT DO NOTHING RETURNING event_id""",
                    (event, dag, key, reason, lifecycle, dag, OPERATIONS, dag),
                ).fetchone()
                outstanding = (
                    inserted
                    or db.execute(
                        """SELECT event_id FROM control.alert_event a
                       WHERE dag_id=%s AND run_id=%s AND reason=%s
                         AND lifecycle_at=%s AND task_id='' AND resolved_at IS NULL AND NOT EXISTS (
                           SELECT FROM control.alert_outbox o WHERE o.alert_id=a.event_id
                       )""",
                        (dag, key, reason, lifecycle),
                    ).fetchone()
                )
                if outstanding:
                    enqueue(
                        db,
                        outstanding[0],
                        reason,
                        mesh,
                        dag,
                        key,
                        url,
                        policy,
                        audit,
                        source="AIRFLOW_CALLBACK"
                        if item.get("failure_callback")
                        else "AIRFLOW_API",
                    )
                    print(reason, dag, key, url)
            if (
                state == "success"
                and audit is None
                and "STATE_AUDIT_INCOMPLETE" not in issues.get(dag, ())
            ):
                db.execute(
                    """UPDATE control.alert_event a SET resolved_at=clock_timestamp()
                       FROM control.mesh_run r WHERE (a.dag_id,a.run_id)=(r.dag_id,r.run_id)
                       AND a.dag_id=%s AND a.resolved_at IS NULL AND a.task_id=''
                       AND (a.run_id=%s OR (a.dag_id=%s AND r.started_at<%s::timestamptz))""",
                    (dag, key, OPERATIONS, start),
                )
        financial_expectation = reconcile_expectations(
            db, policy, inventory.get(FINANCIAL_DAG), now
        )
        backlog, unobservable = db.execute(
            """SELECT count(*) FILTER (WHERE reconciled_at IS NULL),
                      count(*) FILTER (WHERE reconciliation_result='UNOBSERVABLE' AND reconciliation_run=%s)
               FROM control.airflow_callback""",
            (run,),
        ).fetchone()
        result = dict(
            as_of=now.isoformat(),
            runs=len(rows),
            observed_dags=len(inventory),
            registered_observed_dags=len(registered_dags & inventory.keys()),
            dags_with_runs=len({r[0] for r, _ in rows}),
            inventory_status="DEGRADED" if issues or missing or unknown else "OBSERVED",
            inventory_issues=len(issues) + len(missing) + len(unknown),
            failures=failures,
            long_running=late,
            policy_state=policy_state,
            policy_sha256=policy.sha256,
            pending_callbacks=backlog,
            unobservable_callbacks=unobservable,
        )
        snapshot = record(
            db,
            "O01_SNAPSHOT",
            run,
            dict(
                as_of=result["as_of"],
                run_id=run,
                scope="airflow_technical_observation",
                dags=inventory,
                issues=issues,
                missing_registered_dags=missing,
                unregistered_dags=unknown,
                financial_expectation=financial_expectation,
                summary=result,
            ),
        )
        record(db, "O01", run, snapshot["summary"])
        return snapshot["summary"]
