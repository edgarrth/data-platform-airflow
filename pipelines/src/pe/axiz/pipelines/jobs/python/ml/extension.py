"""Tareas adicionales en los DAG propietarios de cada etapa del historial."""

from datetime import timedelta


def history(step):
    from airflow.sdk import Asset, get_current_context, task

    heavy = step in {"P09", "P27", "P16"}
    output = (
        Asset("gold.risk_history.certified")
        if step == "P26"
        else Asset("risk_history." + step.lower() + ".ready")
    )

    @task(
        task_id="process_risk_history",
        pool="heavy_compute" if heavy else "light_io",
        queue="spark" if heavy else "python",
        execution_timeout=timedelta(minutes=25),
        outlets=[output],
    )
    def execute():
        from airflow.sdk.exceptions import AirflowSkipException

        context = get_current_context()
        if (context["dag_run"].conf or {}).get("risk_history") is not True:
            raise AirflowSkipException("Sin solicitud de historial")
        from .datasets import run

        key = run(step)
        context["outlet_events"][output].extra = dict(dataset_id=key)
        return key

    return execute()


def skip_regular_for_history():
    """Una orden de historia sólo procesa riesgo y no mueve cursores financieros."""
    from airflow.sdk import get_current_context
    from airflow.sdk.exceptions import AirflowSkipException

    conf = get_current_context()["dag_run"].conf or {}
    if conf.get("risk_history") is True:
        raise AirflowSkipException("Orden exclusiva de historia de riesgo")
