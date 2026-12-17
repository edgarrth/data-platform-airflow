"""P18-P20 y O01. Separar planes, acciones y evidencia reproducible."""

from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.standard.triggers.external_task import DagStateTrigger
from airflow.sdk import Variable, dag, get_current_context, task
from airflow.timetables.trigger import CronTriggerTimetable
from pe.axiz.pipelines.taxonomy import tags


class WaitForHistoricalRun(TriggerDagRunOperator):
    """Reanuda la espera del mismo DagRun, incluso después de perder el ACK."""

    def execute(self, context):
        self.defer(
            trigger=DagStateTrigger(
                dag_id=self.trigger_dag_id,
                states=self.allowed_states + self.failed_states,
                run_ids=[self.trigger_run_id],
                poll_interval=self.poke_interval,
            ),
            method_name="execute_complete",
            timeout=self.execution_timeout,
        )


def schedule(code, name, cron=None):
    return dag(
        dag_id=name,
        schedule=CronTriggerTimetable(cron, timezone="America/Lima") if cron else None,
        start_date=pendulum.datetime(2026, 1, 1, tz="America/Lima"),
        catchup=False,
        max_active_runs=1,
        tags=tags(code),
        default_args=dict(
            owner="platform_ops",
            pool="control_plane" if code == "O01" else "light_io",
            queue="control" if code == "O01" else "python",
            retries=1,
            retry_delay=timedelta(seconds=20),
            execution_timeout=timedelta(seconds=45) if code == "O01" else timedelta(minutes=3),
        ),
    )


@schedule("P18", "historical_reprocessing")
def historical():
    @task(execution_timeout=timedelta(minutes=20))
    def build_replay_plan():
        from pe.axiz.pipelines.jobs.python.operations.maintenance import plan
        from pe.axiz.pipelines.jobs.spark.runtime import control, warehouse

        ctx = get_current_context()
        conf = ctx["dag_run"].conf or {}
        with control() as db:
            if conf.get("mode") == "publish":
                from pe.axiz.pipelines.jobs.python.operations.historical import prepare

                with warehouse() as target:
                    return prepare(db, target, ctx["run_id"], conf)
            if conf.get("mode", "dry_run") == "dry_run" and conf.get("dataset") in {
                "merchants",
                "authorizations",
            }:
                from pe.axiz.pipelines.jobs.python.operations.historical import preview

                return dict(publish=False, result=preview(db, conf))
            return dict(publish=False, legacy=plan(db, conf))

    @task.branch
    def choose_replay(request):
        return "start_publication" if request["publish"] else "execute_and_verify"

    @task
    def start_publication(request):
        return request["request_id"]

    @task(execution_timeout=timedelta(minutes=20))
    def execute_and_verify(request):
        from pe.axiz.pipelines.jobs.python.operations.maintenance import replay
        from pe.axiz.pipelines.jobs.spark.runtime import control

        with control() as db:
            if "legacy" in request:
                return replay(db, get_current_context()["run_id"], request["legacy"])
            return request["result"]

    @task
    def confirm_historical_release(request):
        from pe.axiz.pipelines.jobs.python.operations.historical import complete
        from pe.axiz.pipelines.jobs.spark.runtime import control, warehouse

        with control() as db, warehouse() as target:
            return complete(db, target, get_current_context()["run_id"], request["request_id"])

    request = build_replay_plan()
    branch = choose_replay(request)
    branch >> execute_and_verify(request)
    start = start_publication(request)
    branch >> start
    key = "{{ ti.xcom_pull(task_ids='start_publication') }}"
    steps = (
        ("rebuild_references", "reference_data_processing", True),
        ("rebuild_authorizations", "authorizations_silver", True),
        ("rebuild_payments", "payments_silver", True),
        ("rebuild_settlements", "settlements_silver", True),
        ("rebuild_disputes", "disputes_silver", True),
        ("reconcile_financial_cut", "financial_reconciliation", False),
        ("build_historical_gold", "financial_gold_build", False),
        ("verify_inventory", "metadata_inventory", False),
        ("verify_lineage", "metadata_lineage_sync", False),
        ("verify_quality", "metadata_quality_sync", False),
        ("verify_governance", "metadata_governance_sync", False),
        ("publish_historical_gold", "gold_iceberg_publication", False),
        ("build_historical_semantic", "semantic_model_build", False),
        ("publish_historical_semantic", "semantic_publication", False),
    )
    parent = start
    for task_id, dag_id, silver in steps:
        child = TriggerDagRunOperator(
            task_id=task_id,
            trigger_dag_id=dag_id,
            logical_date=None,
            trigger_run_id=f"manual__p18_{key}",
            conf={"historical_request": key} if silver else {},
            openlineage_inject_parent_info=False,
            skip_when_already_exists=True,
            fail_when_dag_is_paused=True,
        )
        confirmation = WaitForHistoricalRun(
            task_id=f"await_{task_id}",
            trigger_dag_id=dag_id,
            trigger_run_id=f"manual__p18_{key}",
            trigger_rule="none_failed_min_one_success",
            execution_timeout=timedelta(minutes=45),
        )
        parent >> child >> confirmation
        parent >> confirmation
        parent = confirmation
    parent >> confirm_historical_release(request)


@schedule("P19", "data_retention_maintenance", "30 4 * * *")
def retention():
    @task
    def inventory_and_protect():
        from pe.axiz.pipelines.jobs.python.operations.maintenance import inventory
        from pe.axiz.pipelines.jobs.spark.runtime import control

        with control() as db:
            return inventory(db)

    @task.branch
    def branch_authorization():
        dry_run = (get_current_context()["dag_run"].conf or {}).get("dry_run", True)
        if type(dry_run) is not bool:
            raise ValueError("La simulación requiere un valor booleano")
        return "record_dry_run" if dry_run else "apply_policy"

    @task
    def apply_policy():
        from pe.axiz.pipelines.jobs.python.operations.maintenance import maintain
        from pe.axiz.pipelines.jobs.spark.runtime import control

        with control() as db:
            return maintain(
                db, get_current_context()["run_id"], get_current_context()["dag_run"].conf or {}
            )

    @task
    def verify_retention(result):
        if result["dry_run"] or not result.get("approval_id") or result["deleted"] < 0:
            raise ValueError("El recibo no acredita una ejecución autorizada")
        return result["deleted"]

    choice = branch_authorization()
    inventory_and_protect() >> choice
    dry = apply_policy.override(task_id="record_dry_run")()
    applied = apply_policy()
    choice >> [dry, applied]
    verify_retention(applied)


@schedule("P20", "pipeline_recovery", "*/10 * * * *")
def recovery():
    @task
    def reconcile_durable_state():
        from pe.axiz.pipelines.jobs.python.operations.maintenance import recover
        from pe.axiz.pipelines.jobs.spark.runtime import control

        with control() as db:
            return recover(db, get_current_context()["run_id"])

    @task
    def recover_delivery_receipts(result):
        from pe.axiz.pipelines.jobs.python.processing.delivery import Conflict, deliver

        if result["pending"]:
            return deliver()
        if result["delivery_conflicts"]:
            raise Conflict("Quedan entregas en conflicto tras reconciliar")
        return 0

    @task
    def recover_financial_cut():
        from pe.axiz.pipelines.jobs.python.ingestion.connections import db
        from pe.axiz.pipelines.jobs.python.operations.recovery import reconcile
        from pe.axiz.pipelines.jobs.python.processing.financial import pending_cut

        with db() as conn:
            cut = pending_cut(conn)
        if not cut:
            return None
        result = reconcile(cut)
        if result["state"] == "success":
            with db() as conn:
                if pending_cut(conn) == cut:
                    raise RuntimeError("La recuperación terminó sin confirmar el corte pendiente")
        if result["state"] == "paused":
            print("Recuperación de P15 pendiente por pausa del DAG")
        return result

    state = reconcile_durable_state()
    recover_delivery_receipts(state)
    state >> recover_financial_cut()


@schedule("O01", "mesh_operations_control", "*/2 * * * *")
def operations():
    @task
    def collect_state():
        from pe.axiz.pipelines.jobs.python.operations.mesh import observe
        from pe.axiz.pipelines.jobs.python.operations.policy import VARIABLE, load
        from pe.axiz.pipelines.jobs.spark.runtime import control

        run_id = get_current_context()["run_id"]
        raw = Variable.get(VARIABLE, default=None)
        with control() as db:
            policy, state = load(db, raw, run_id)
            return observe(db, run_id, policy, state)

    @task
    def evaluate_meshes():
        from pe.axiz.pipelines.jobs.spark.runtime import control

        with control() as db:
            return db.execute(
                "SELECT count(*) FROM control.alert_event WHERE resolved_at IS NULL AND acknowledged_at IS NULL"
            ).fetchone()[0]

    @task(trigger_rule="all_done")
    def dispatch_and_report():
        from contextlib import closing

        from pe.axiz.pipelines.jobs.python.operations.alert_outbox import dispatch
        from pe.axiz.pipelines.jobs.python.operations.reports import record
        from pe.axiz.pipelines.jobs.python.operations.snapshots import lock_inventory, publish, read
        from pe.axiz.pipelines.jobs.spark.runtime import control, storage

        delivery, dispatch_error = None, None
        try:
            delivery = dispatch()
        except Exception as exc:
            dispatch_error = exc
        print("Entrega local", delivery)
        context = get_current_context()
        run_id = context["run_id"]
        with control() as db:
            snapshot = read(db, run_id)
        if snapshot is None:
            if dispatch_error:
                raise dispatch_error
            return dict(delivery=delivery, observation="UNAVAILABLE")
        with control() as db, db.transaction(), closing(storage("operations_storage")) as s3:
            lock_inventory(db, run_id)
            report = publish(s3, snapshot)
            saved = record(db, "O01_PUBLICATION", run_id, report)
        if saved != report:
            raise RuntimeError("La publicación difiere del antecedente de auditoría")
        open_alerts = context["ti"].xcom_pull(task_ids="evaluate_meshes")
        print("Malla de ejecución", snapshot["summary"], "alertas abiertas", open_alerts)
        print("Artefactos", saved)
        if dispatch_error:
            raise dispatch_error
        return dict(**saved, delivery=delivery, open_alerts=open_alerts)

    @task(trigger_rule="one_failed", retries=0)
    def preserve_failure():
        raise RuntimeError("La malla de control tuvo una tarea fallida")

    runs = collect_state()
    alerts = evaluate_meshes()
    delivery = dispatch_and_report()
    runs >> alerts >> delivery
    [runs, alerts, delivery] >> preserve_failure()


historical()
retention()
recovery()
operations()
