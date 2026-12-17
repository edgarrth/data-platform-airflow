"""Reconciliación de callbacks con ejecuciones observadas por la API pública."""

import json
from datetime import UTC, datetime, timedelta
from uuid import NAMESPACE_URL, uuid5

from .alert_outbox import enqueue
from .task_observations import terminal_failures

EXPECTED = {"TASK_FAILED": "failed", "TASK_RETRY": "up_for_retry", "TASK_SUCCEEDED": "success"}
EPOCH = datetime.fromtimestamp(0, UTC)
API_SETTLING = timedelta(minutes=2)


def pending(db, dags):
    rows = db.execute(
        """SELECT dag_id,run_id,task_id,map_index,try_number
           FROM control.airflow_callback
           WHERE reconciled_at IS NULL AND next_check_at<=clock_timestamp() AND dag_id=ANY(%s)
           ORDER BY next_check_at,occurred_at,dag_id,run_id,task_id
           LIMIT 250""",
        (sorted(dags),),
    ).fetchall()
    open_alerts = db.execute(
        """SELECT a.dag_id,a.run_id,a.task_id,a.map_index,a.try_number
           FROM control.alert_event a JOIN control.mesh_run r USING(dag_id,run_id)
           WHERE a.task_id<>'' AND a.resolved_at IS NULL AND a.dag_id=ANY(%s)
           ORDER BY r.observed_at DESC,a.created_at DESC LIMIT 50""",
        (sorted(dags),),
    ).fetchall()
    return list(dict.fromkeys([*rows, *open_alerts]))


def defer_run(db, dag, run, observation):
    db.execute(
        """UPDATE control.airflow_callback
           SET check_attempts=check_attempts+1,
               next_check_at=clock_timestamp()+make_interval(secs=>LEAST(900,30*(check_attempts+1))),
               reconciled_at=CASE WHEN occurred_at<statement_timestamp()-interval '1 day' THEN clock_timestamp() END,
               reconciliation_run=CASE WHEN occurred_at<statement_timestamp()-interval '1 day' THEN %s END,
               reconciliation_result=CASE WHEN occurred_at<statement_timestamp()-interval '1 day' THEN 'UNOBSERVABLE' END
           WHERE dag_id=%s AND run_id=%s AND reconciled_at IS NULL AND next_check_at<=clock_timestamp()""",
        (observation, dag, run),
    )


def alert_task(db, policy, run, mesh, url, position, event, occurred, source, audit=None):
    dag, run_id = run
    task, mapped, attempt = position
    settings = policy.task_settings(dag, task)
    if (
        dag == "mesh_operations_control"
        or not settings["enabled"]
        or event not in settings["events"]
        or (event == "TASK_RETRY" and attempt < settings.get("notify_on_retry_after", 1))
    ):
        return
    alert = uuid5(NAMESPACE_URL, json.dumps([url, task, mapped, attempt, event]))
    inserted = db.execute(
        """INSERT INTO control.alert_event(event_id,dag_id,run_id,reason,task_id,map_index,try_number,created_at)
           VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
           ON CONFLICT DO NOTHING RETURNING event_id""",
        (alert, dag, run_id, event, task, mapped, attempt, occurred),
    ).fetchone()
    if inserted:
        enqueue(
            db,
            alert,
            event,
            mesh,
            dag,
            run_id,
            url,
            policy,
            audit,
            callback=dict(task_id=task, map_index=mapped, try_number=attempt),
            source=source,
        )


def success_end(state, recorded):
    if (
        recorded.get("task_audit_complete") is not True
        or state.get("airflow_audit")
        or state.get("state") != "success"
        or not state.get("end_date")
    ):
        return None
    finish = datetime.fromisoformat(state["end_date"])
    audit = recorded.get("airflow_audit")
    if (
        audit
        and recorded["state"] == "success"
        and abs(datetime.fromisoformat(audit["when"]) - finish) <= timedelta(seconds=5)
    ):
        return None
    return finish


def resolve_task(db, dag, run, state, finish):
    db.execute(
        """UPDATE control.alert_event SET resolved_at=%s
           WHERE dag_id=%s AND run_id=%s AND task_id=%s AND map_index=%s
             AND try_number<%s AND created_at<=%s AND resolved_at IS NULL""",
        (finish, dag, run, state["task_id"], state["map_index"], state["try_number"], finish),
    )


def reconcile(db, policy, dag, run, mesh, url, recorded, now, observation):
    audit = recorded.get("airflow_audit")
    callbacks = db.execute(
        """SELECT task_id,map_index,try_number,event_type,occurred_at,lifecycle_at
           FROM control.airflow_callback
           WHERE dag_id=%s AND run_id=%s AND reconciled_at IS NULL AND next_check_at<=clock_timestamp()
           ORDER BY occurred_at,task_id,map_index,try_number,event_type
           LIMIT 250 FOR UPDATE SKIP LOCKED""",
        (dag, run),
    ).fetchall()
    observed = {
        (row["task_id"], row["map_index"], row["try_number"]): row
        for row in [*recorded.get("task_attempts", ()), *recorded.get("tasks", ())]
    }
    current = {(row["task_id"], row["map_index"]): row for row in recorded.get("tasks", ())}
    results = []
    for task, mapped, attempt, event, occurred, lifecycle in callbacks:
        # Para sucesos de DAG la API sigue siendo la fuente del estado terminal.
        verified = False
        complete = True
        if task:
            state = observed.get((task, mapped, attempt), {})
            latest = current.get((task, mapped), {})
            later_attempt = latest.get("try_number", 0) > attempt
            matches = state.get("state") == EXPECTED[event] or (
                event == "TASK_RETRY" and later_attempt and state.get("state") == "failed"
            )
            complete = bool(state)
            verified = matches and not state.get("airflow_audit")
            if event == "TASK_SUCCEEDED":
                complete = complete and recorded.get("task_audit_complete") is True
                finish = success_end(state, recorded)
                verified = verified and finish is not None
            if verified and event == "TASK_SUCCEEDED":
                resolve_task(db, dag, run, state, finish)
            elif verified:
                finish = (
                    datetime.fromisoformat(state["end_date"]) if state.get("end_date") else occurred
                )
                alert_task(
                    db,
                    policy,
                    (dag, run),
                    mesh,
                    url,
                    (task, mapped, attempt),
                    event,
                    finish,
                    "AIRFLOW_CALLBACK",
                )
        else:
            expected = "failed" if event == "DAG_FAILED" else "success"
            start = (
                datetime.fromisoformat(recorded["start_date"])
                if recorded.get("start_date")
                else EPOCH
            )
            finish = (
                datetime.fromisoformat(recorded["end_date"]) if recorded.get("end_date") else None
            )
            same_lifecycle = lifecycle == start or (
                lifecycle == EPOCH
                and finish is not None
                and start <= occurred
                and abs(occurred - finish) <= API_SETTLING
            )
            verified = recorded["state"] == expected and same_lifecycle and audit is None
            if verified and event == "DAG_FAILED":
                recorded["failure_callback"] = True
        age = now - occurred
        result = "VERIFIED" if verified else "MISMATCH" if complete else "UNOBSERVABLE"
        if not verified and (age < API_SETTLING or (not complete and age < timedelta(days=1))):
            db.execute(
                """UPDATE control.airflow_callback
                   SET check_attempts=check_attempts+1,
                       next_check_at=clock_timestamp()+make_interval(secs=>LEAST(900,30*(check_attempts+1)))
                   WHERE (dag_id,run_id,task_id,map_index,try_number,event_type,lifecycle_at)=(%s,%s,%s,%s,%s,%s,%s)
                     AND reconciled_at IS NULL""",
                (dag, run, task, mapped, attempt, event, lifecycle),
            )
            continue
        db.execute(
            """UPDATE control.airflow_callback
               SET reconciled_at=clock_timestamp(),reconciliation_run=%s,reconciliation_result=%s
               WHERE (dag_id,run_id,task_id,map_index,try_number,event_type,lifecycle_at)=(%s,%s,%s,%s,%s,%s,%s)
                 AND reconciled_at IS NULL""",
            (observation, result, dag, run, task, mapped, attempt, event, lifecycle),
        )
        results.append(
            dict(
                task_id=task or None,
                map_index=mapped,
                try_number=attempt,
                event_type=event,
                occurred_at=occurred.isoformat(),
                status=result,
            )
        )
    for task, end in terminal_failures(recorded, now):
        position = task["task_id"], task["map_index"], task["try_number"]
        alert_task(
            db,
            policy,
            (dag, run),
            mesh,
            url,
            position,
            "TASK_FAILED",
            end,
            "AIRFLOW_API",
            audit=task.get("airflow_audit") or audit,
        )
    open_tasks = db.execute(
        """SELECT DISTINCT task_id,map_index FROM control.alert_event
           WHERE dag_id=%s AND run_id=%s AND task_id<>'' AND resolved_at IS NULL""",
        (dag, run),
    ).fetchall()
    for position in open_tasks:
        task = current.get(position, {})
        finish = success_end(task, recorded)
        if (
            finish
            and task.get("start_date")
            and datetime.fromisoformat(task["start_date"]) < finish
        ):
            resolve_task(db, dag, run, task, finish)
    return results
