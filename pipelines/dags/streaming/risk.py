"""F02 y rama operacional de M07. El aviso sólo despierta al consumidor."""

from datetime import timedelta

import pendulum
from airflow.sdk import Asset, dag, get_current_context, task
from airflow.sdk.exceptions import AirflowSkipException
from airflow.timetables.assets import AssetOrTimeSchedule
from airflow.timetables.trigger import CronTriggerTimetable
from pe.axiz.pipelines.taxonomy import tags


def register(process, name, schedule, output):
    @dag(
        dag_id=name,
        schedule=schedule,
        start_date=pendulum.datetime(2026, 1, 1, tz="America/Lima"),
        catchup=False,
        max_active_runs=1,
        tags=tags(process),
        default_args=dict(
            owner="risk_data",
            pool="light_io",
            queue="python",
            retries=1,
            retry_delay=timedelta(seconds=30),
            execution_timeout=timedelta(minutes=4),
        ),
    )
    def reconcile():
        @task
        def resolve_committed_windows():
            from pe.axiz.pipelines.jobs.python.streaming.risk import pending
            from pe.axiz.pipelines.jobs.spark.runtime import control

            with control() as db:
                return pending(db, process)

        @task(pool="heavy_compute", queue="spark", execution_timeout=timedelta(minutes=25))
        def merge_revisions(window):
            from pe.axiz.pipelines.jobs.python.processing.plans import submit

            submit(window, operation=process)
            return window

        @task(outlets=[output])
        def publish_snapshot(window):
            from pe.axiz.pipelines.jobs.spark.runtime import control

            with control() as db:
                row = db.execute(
                    "SELECT dataset,snapshot_id,gold_snapshot_id FROM control.risk_publication WHERE window_id=%s AND owner=%s",
                    (window, process),
                ).fetchone()
                if not row:
                    raise AirflowSkipException("No hay un snapshot certificado")
                get_current_context()["outlet_events"][output].extra = dict(
                    window_id=window,
                    dataset=row[0],
                    snapshot_id=str(row[1]),
                    gold_snapshot_id=str(row[2]) if row[2] else None,
                )
            return window

        @task
        def confirm(window):
            from pe.axiz.pipelines.jobs.spark.runtime import control

            with control() as db:
                db.execute(
                    "UPDATE control.risk_publication SET emitted_at=clock_timestamp() WHERE window_id=%s AND owner=%s AND emitted_at IS NULL",
                    (window, process),
                )

        if process == "M07":

            @task(pool="heavy_compute")
            def batch_inference():
                from pe.axiz.pipelines.jobs.python.ml.worker import isolated
                from pe.axiz.pipelines.jobs.spark.runtime import control

                ctx = get_current_context()
                with control() as db:
                    if not db.execute("SELECT 1 FROM ml_control.active LIMIT 1").fetchone():
                        raise AirflowSkipException("Sin modelo aprobado")
                conf = ctx["dag_run"].conf or {}
                if set(conf) == {"resolution_id"}:
                    raise AirflowSkipException("Ejecución autorizada de corrección")
                if set(conf) - {"business_date"}:
                    raise ValueError("Sólo se permite business_date")
                cutoff = (
                    ctx["dag_run"].run_after.astimezone(pendulum.timezone("America/Lima")).date()
                )
                if conf:
                    from datetime import date

                    requested = date.fromisoformat(conf["business_date"])
                    if requested > cutoff:
                        raise ValueError("Fecha futura")
                    cutoff = requested
                result = isolated("M07", dict(cutoff=cutoff.isoformat()))
                if not result:
                    raise AirflowSkipException("Sin observaciones al corte")
                return sorted(result.values())

            @task(pool="heavy_compute", queue="spark", execution_timeout=timedelta(minutes=25))
            def commit_predictions(batch_id):
                from pe.axiz.pipelines.jobs.python.processing.plans import submit
                from pe.axiz.pipelines.jobs.spark.runtime import control

                submit(batch_id, operation="M07_BATCH")
                with control() as db:
                    row = db.execute(
                        "SELECT snapshot_id FROM ml_control.batch_commit WHERE batch_id=%s",
                        (batch_id,),
                    ).fetchone()
                    if not row:
                        raise ValueError("Snapshot de predicciones ausente")
                    return dict(batch_id=batch_id, snapshot_id=str(row[0]))

            @task(outlets=[output])
            def publish_batch(snapshot):
                get_current_context()["outlet_events"][output].extra = snapshot

            publish_batch.expand(snapshot=commit_predictions.expand(batch_id=batch_inference()))

            @task(
                outlets=[output],
                pool="heavy_compute",
                queue="spark",
                execution_timeout=timedelta(minutes=30),
            )
            def publish_resolution():
                from uuid import UUID

                from pe.axiz.pipelines.jobs.python.ml.worker import isolated
                from pe.axiz.pipelines.jobs.python.processing.plans import submit
                from pe.axiz.pipelines.jobs.spark.runtime import control

                context = get_current_context()
                conf = context["dag_run"].conf or {}
                if set(conf) != {"resolution_id"}:
                    raise AirflowSkipException("Sin orden de corrección")
                approval = str(UUID(conf["resolution_id"]))
                resolved = isolated("M07_RESOLVE", dict(approval_id=approval))
                if resolved != approval:
                    raise ValueError("Cambió la orden de corrección")
                submit(approval, operation="M07_RESOLVE")
                with control() as db:
                    result = db.execute(
                        """SELECT silver_snapshot_id,gold_snapshot_id
                           FROM ml_control.prediction_resolution_commit WHERE approval_id=%s""",
                        (approval,),
                    ).fetchone()
                if not result:
                    raise ValueError("La corrección carece de snapshots comprometidos")
                context["outlet_events"][output].extra = dict(
                    resolution_id=approval,
                    snapshot_id=str(result[0]),
                    gold_snapshot_id=str(result[1]),
                )

            publish_resolution()
        confirm.expand(
            window=publish_snapshot.expand(
                window=merge_revisions.expand(window=resolve_committed_windows())
            )
        )

    return reconcile()


f02 = register(
    "F02",
    "flink_operational_reconciliation",
    Asset("bronze.risk_alerts.ready")
    | Asset("bronze.risk_correlations.ready")
    | Asset("bronze.risk_velocity.ready")
    | Asset("bronze.risk_kpis_provisional.ready"),
    Asset("silver.risk_signals.ready"),
)
m07 = register(
    "M07",
    "ml_batch_inference",
    AssetOrTimeSchedule(
        timetable=CronTriggerTimetable("0 3 * * *", timezone="America/Lima"),
        assets=Asset("bronze.risk_predictions.ready")
        | Asset("ml.model.active")
        | Asset("gold_ml.features.ready"),
    ),
    Asset("gold_ml.predictions.ready"),
)
