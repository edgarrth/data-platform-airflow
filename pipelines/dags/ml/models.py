"""Candidatos sintéticos. La publicación depende de una aprobación independiente."""

from datetime import timedelta
from uuid import UUID

import pendulum
from airflow.sdk import Asset, dag, get_current_context, task
from airflow.sdk.exceptions import AirflowSkipException
from airflow.timetables.assets import AssetOrTimeSchedule
from airflow.timetables.trigger import CronTriggerTimetable
from pe.axiz.pipelines.taxonomy import tags

TZ = "America/Lima"
FEATURES = Asset("gold_ml.features.ready")
CANDIDATE = Asset("ml.candidate.ready")
VALIDATED = Asset("ml.validation.completed")
ACTIVE = Asset("ml.model.active")


def model_dag(code, name, schedule):
    return dag(
        dag_id=name,
        schedule=schedule,
        start_date=pendulum.datetime(2026, 1, 1, tz=TZ),
        catchup=False,
        max_active_runs=1,
        tags=tags(code),
        default_args=dict(
            owner="risk_data",
            pool="light_io",
            queue="python",
            retries=1,
            retry_delay=timedelta(seconds=20),
            execution_timeout=timedelta(minutes=18),
        ),
    )


@model_dag("M01", "ml_feature_build", [Asset("gold.risk_history.certified")])
def feature_build():
    @task(
        pool="heavy_compute",
        queue="spark",
        execution_timeout=timedelta(minutes=26),
        outlets=[FEATURES],
    )
    def freeze_point_in_time_features():
        from pe.axiz.pipelines.jobs.python.ml.datasets import run

        key = run("M01")
        get_current_context()["outlet_events"][FEATURES].extra = {"dataset_id": key}
        return key

    freeze_point_in_time_features()


def training(code, name):
    @model_dag(code, name, None)
    def model():
        @task
        def freeze_training_input():
            from pe.axiz.pipelines.jobs.python.ml.datasets import read, resolve
            from pe.axiz.pipelines.jobs.spark.runtime import control

            ctx = get_current_context()
            conf = ctx["dag_run"].conf or {}
            if set(conf) - {"dataset_id"}:
                raise ValueError("Parámetro no permitido")
            with control() as db:
                key = UUID(conf["dataset_id"]) if conf else resolve(db, "M01")[0]
                read(db, key)
            return dict(dataset=str(key), run=ctx["run_id"])

        @task(pool="heavy_compute", outlets=[CANDIDATE])
        def fit_and_calibrate(training_input):
            from pe.axiz.pipelines.jobs.python.ml.worker import isolated

            result = isolated(code, training_input)
            get_current_context()["outlet_events"][CANDIDATE].extra = dict(candidate_id=result)
            return result

        fit_and_calibrate(freeze_training_input())

    return model()


@model_dag("M05", "ml_model_validation", [CANDIDATE])
def validation():
    @task
    def resolve_candidates():
        from pe.axiz.pipelines.jobs.spark.runtime import control

        with control() as db:
            keys = [
                str(k)
                for (
                    k,
                ) in db.execute("""SELECT c.candidate_id FROM ml_control.candidate c LEFT JOIN ml_control.validation v USING(candidate_id)
          WHERE v.validation_id IS NULL ORDER BY trained_at LIMIT 12""")
            ]
            if not keys:
                raise AirflowSkipException("No quedan candidatos por validar")
            return keys

    @task(pool="heavy_compute", outlets=[VALIDATED])
    def independent_holdout(keys):
        from pe.axiz.pipelines.jobs.python.ml.worker import isolated

        result = isolated("M05", dict(candidates=keys))
        get_current_context()["outlet_events"][VALIDATED].extra = dict(validation_ids=result)
        return result

    independent_holdout(resolve_candidates())


@model_dag("M06", "ml_model_publication", None)
def publication():
    @task
    def authorize_approval():
        from pe.axiz.pipelines.jobs.spark.runtime import control

        conf = get_current_context()["dag_run"].conf or {}
        if set(conf) != {"approval_id"}:
            raise PermissionError("Se requiere approval_id")
        key = UUID(conf["approval_id"])
        with control() as db:
            if not db.execute(
                """SELECT 1 FROM ml_control.approval JOIN ml_control.validation USING(validation_id)
             WHERE decision='APPROVED' AND approval_id=%s""",
                (key,),
            ).fetchone():
                raise PermissionError("Aprobación no válida")
        return str(key)

    @task
    def verify_catalog(key):
        from pe.axiz.pipelines.jobs.python.ml.governance import sync
        from pe.axiz.pipelines.jobs.spark.runtime import control

        with control() as db:
            sync(db)
        return key

    @task(outlets=[ACTIVE])
    def compare_and_set(key):
        from pe.axiz.pipelines.jobs.python.ml.worker import isolated

        result = isolated("M06", dict(approval_id=key))
        get_current_context()["outlet_events"][ACTIVE].extra = dict(candidate_id=result)
        return result

    compare_and_set(verify_catalog(authorize_approval()))


def monitor(code, name, cron):
    @model_dag(code, name, CronTriggerTimetable(cron, timezone=TZ))
    def evaluate():
        @task(pool="heavy_compute")
        def measure():
            from pe.axiz.pipelines.jobs.python.ml.worker import isolated
            from pe.axiz.pipelines.jobs.spark.runtime import control

            ctx = get_current_context()
            conf = ctx["dag_run"].conf or {}
            instant = (
                pendulum.parse(conf["as_of"], strict=True)
                if "as_of" in conf
                else ctx["dag_run"].run_after
            )
            with control() as db:
                if not db.execute("SELECT 1 FROM ml_control.active LIMIT 1").fetchone():
                    raise AirflowSkipException("Sin modelo aprobado")
            cutoff = instant.astimezone(pendulum.timezone(TZ)).isoformat()
            return dict(cutoff=cutoff, states=isolated(code, dict(cutoff=cutoff)))

        measured = measure()
        if code == "M08":

            @task(
                pool="heavy_compute",
                queue="spark",
                execution_timeout=timedelta(minutes=25),
                outlets=[Asset("gold_ml.risk_aggregates.ready")],
            )
            def publish_aggregates(result):
                from pe.axiz.pipelines.jobs.python.ml.risk_aggregates import freeze
                from pe.axiz.pipelines.jobs.python.processing.plans import submit
                from pe.axiz.pipelines.jobs.spark.runtime import control

                with control() as db:
                    publication = freeze(db, result["cutoff"])
                if not publication:
                    raise AirflowSkipException("Sin evaluaciones publicables")
                submit(publication, operation="M08_AGGREGATES")

            publish_aggregates(measured)

    return evaluate()


@model_dag(
    "M10",
    "ml_governance_sync",
    AssetOrTimeSchedule(
        timetable=CronTriggerTimetable("15 * * * *", timezone=TZ), assets=VALIDATED | ACTIVE
    ),
)
def governance():
    @task
    def upsert_model_entities():
        from pe.axiz.pipelines.jobs.python.ml.governance import sync
        from pe.axiz.pipelines.jobs.spark.runtime import control

        with control() as db:
            return sync(db)

    upsert_model_entities()


feature_build()
credit = training("M02", "credit_risk_training")
fraud = training("M03", "transaction_fraud_training")
merchant = training("M04", "merchant_risk_training")
validation()
publication()
performance = monitor("M08", "ml_performance_evaluation", "0 6 * * 1")
drift = monitor("M09", "ml_drift_monitoring", "0 5 * * *")
governance()
