"""Registra transiciones nativas de Airflow para su reconciliación por O01."""

import logging
from collections.abc import Callable, Mapping
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from pluggy import HookimplMarker

    hookimpl: HookimplMarker
else:
    from airflow.policies import hookimpl

LOGGER = logging.getLogger(__name__)
CREDENTIAL = Path("/run/secrets/alert_callback")
Context = Mapping[str, Any]


def record(context: Context, event: str, *, task_event: bool = False) -> None:
    import psycopg  # type: ignore[import-not-found]

    identity: tuple[str, str, str, int, int] | None = None
    lifecycle: datetime | None = None
    try:
        if task_event:
            task = context["ti"]
            identity = (task.dag_id, task.run_id, task.task_id, task.map_index, task.try_number)
        else:
            run = context.get("dag_run")
            if run is None:
                identity = (context["dag"].dag_id, context["run_id"], "", -1, 0)
            else:
                identity = (run.dag_id, run.run_id, "", -1, 0)
                lifecycle = run.start_date
        with psycopg.connect(
            host="postgres-platform",
            dbname="platform_control",
            user="alert_callback",
            password=CREDENTIAL.read_text().strip(),
            connect_timeout=2,
            options="-c statement_timeout=2000 -c lock_timeout=1000",
            application_name="airflow-lifecycle",
            autocommit=True,
        ) as db:
            db.execute(
                "SELECT control.record_airflow_callback(%s,%s,%s,%s,%s,%s,%s)",
                (*identity, event, lifecycle),
            )
    except (KeyError, AttributeError, TypeError, ValueError, OSError, psycopg.Error) as error:
        LOGGER.error(
            "Registro de callback fallido %s %r (%s)", event, identity, type(error).__name__
        )


def task_failed(context: Context) -> None:
    record(context, "TASK_FAILED", task_event=True)


def task_retry(context: Context) -> None:
    record(context, "TASK_RETRY", task_event=True)


def task_succeeded(context: Context) -> None:
    record(context, "TASK_SUCCEEDED", task_event=True)


def dag_failed(context: Context) -> None:
    record(context, "DAG_FAILED")


def dag_succeeded(context: Context) -> None:
    record(context, "DAG_SUCCEEDED")


def append_callback(target: Any, name: str, callback: Callable[[Context], None]) -> None:
    configured = getattr(target, name) or []
    callbacks = list(configured) if isinstance(configured, (list, tuple)) else [configured]
    if callback not in callbacks:
        setattr(target, name, [*callbacks, callback])


@hookimpl
def task_policy(task: Any) -> None:
    if any(tag.startswith("mesh_") for tag in task.dag.tags):
        append_callback(task, "on_failure_callback", task_failed)
        append_callback(task, "on_retry_callback", task_retry)
        append_callback(task, "on_success_callback", task_succeeded)


@hookimpl
def dag_policy(dag: Any) -> None:
    if any(tag.startswith("mesh_") for tag in dag.tags):
        append_callback(dag, "on_failure_callback", dag_failed)
        append_callback(dag, "on_success_callback", dag_succeeded)
