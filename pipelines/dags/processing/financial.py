"""P15 y P16. La conciliación y la construcción de candidato no certifican la release."""

from datetime import timedelta

import pendulum
from airflow.sdk import Asset, dag, task, task_group
from pe.axiz.pipelines.taxonomy import tags

DEFAULTS = dict(
    owner="payments_data",
    pool="light_io",
    queue="python",
    retries=1,
    retry_delay=timedelta(seconds=20),
    execution_timeout=timedelta(minutes=4),
)
START = pendulum.datetime(2026, 1, 1, tz="America/Lima")
PASSED = Asset("reconciliation.passed")
GOLD = Asset("gold.candidate.validated")


@dag(
    dag_id="financial_reconciliation",
    schedule=Asset("silver.payments.ready") & Asset("silver.settlements.ready"),
    start_date=START,
    max_active_runs=1,
    catchup=False,
    default_args=DEFAULTS,
    tags=tags("P15"),
    access_control={
        "FinancialRecovery": {
            "DAGs": {"can_read", "can_edit"},
            "DAG Runs": {"can_read", "can_create"},
        }
    },
)
def financial():
    @task
    def check_matching_windows():
        from airflow.sdk import get_current_context
        from airflow.sdk.exceptions import AirflowSkipException
        from pe.axiz.pipelines.jobs.python.ingestion.connections import db
        from pe.axiz.pipelines.jobs.python.processing.financial import ready_cut

        run = get_current_context()["dag_run"]
        with db() as conn:
            cut = ready_cut(conn, run.conf or {})
        if not cut:
            raise AirflowSkipException("Sin un corte vigente pendiente de conciliación")
        return cut

    @task_group
    def check(cut):
        @task
        def totals(cut, name):
            from pe.axiz.pipelines.jobs.python.processing.financial import totals
            from pe.axiz.pipelines.jobs.spark.runtime import warehouse

            with warehouse() as dst:
                return totals(dst, cut, name)

        @task
        def compare_and_explain(payments, settlements):
            from pe.axiz.pipelines.jobs.python.processing.financial import compare

            return compare(payments, settlements)

        return compare_and_explain(
            totals.override(task_id="payment_totals")(cut, "payments"),
            totals.override(task_id="settlement_totals")(cut, "settlements"),
        )

    @task
    def quality_gate(cut, report):
        from pe.axiz.pipelines.jobs.python.ingestion.connections import db
        from pe.axiz.pipelines.jobs.python.processing.financial import save

        with db() as conn:
            return save(conn, cut, report)

    @task(outlets=[PASSED])
    def publish_reconciliation(cut, key):
        from airflow.sdk import get_current_context
        from airflow.sdk.exceptions import AirflowSkipException
        from pe.axiz.pipelines.jobs.python.ingestion.connections import db
        from pe.axiz.pipelines.jobs.python.processing.financial import can_publish

        with db() as conn:
            if not can_publish(conn, cut, key):
                raise AirflowSkipException("Sin conciliación aprobada y pendiente para el corte")
        get_current_context()["outlet_events"][PASSED].extra = {"reconciliation_id": key}
        return key

    @task
    def confirm_publication(key):
        from pe.axiz.pipelines.jobs.python.ingestion.connections import db
        from pe.axiz.pipelines.jobs.python.processing.financial import confirm_publication

        with db() as conn:
            confirm_publication(conn, key)

    cut = check_matching_windows()
    confirm_publication(publish_reconciliation(cut, quality_gate(cut, check(cut))))


@dag(
    dag_id="financial_gold_build",
    schedule=PASSED
    | Asset("silver.references.ready")
    | Asset("silver.authorizations.ready")
    | Asset("silver.disputes.ready"),
    start_date=START,
    max_active_runs=1,
    catchup=False,
    default_args=DEFAULTS,
    tags=tags("P16"),
)
def gold():
    @task
    def check_certified_inputs():
        from pe.axiz.pipelines.jobs.python.ml.extension import skip_regular_for_history

        skip_regular_for_history()

        from airflow.sdk.exceptions import AirflowSkipException
        from pe.axiz.pipelines.jobs.python.ingestion.connections import db
        from pe.axiz.pipelines.jobs.python.processing.financial import candidate

        with db() as conn:
            key = candidate(conn)
        if not key:
            raise AirflowSkipException("Falta conciliación o un corte Silver")
        return key

    @task(pool="heavy_compute", queue="spark", execution_timeout=timedelta(minutes=25))
    def build_dimensions_facts_marts(key):
        from pe.axiz.pipelines.jobs.python.processing.plans import submit

        submit(key, gold=True)
        return key

    @task
    def quality_gate(key):
        from pe.axiz.pipelines.jobs.python.ingestion.connections import db

        with db() as conn:
            row = conn.execute(
                """SELECT snapshots,counts,verification,silver FROM control.gold_candidate
                WHERE release_id=%s AND built_at IS NOT NULL""",
                (key,),
            ).fetchone()
        if not row:
            raise ValueError("Candidato incompleto")
        snapshots, counts, verification, inputs = row
        history = inputs.get("risk_history", {}).get("marts", {})
        expected = 12 + len(history) + int("risk_evaluation" in inputs)
        if (
            len(snapshots) != expected
            or snapshots.keys() != counts.keys()
            or not verification["passed"]
        ):
            raise ValueError("Candidato incompleto")
        return key

    @task(outlets=[GOLD])
    def publish_candidate_manifest(key):
        from airflow.sdk import get_current_context

        get_current_context()["outlet_events"][GOLD].extra = {"release_id": key}
        return key

    from pe.axiz.pipelines.jobs.python.ml.extension import history as risk_history

    risk_history("P16")
    publish_candidate_manifest(quality_gate(build_dimensions_facts_marts(check_certified_inputs())))


financial()
gold()
