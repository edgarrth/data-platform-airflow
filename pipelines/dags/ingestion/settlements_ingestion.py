"""P01. Contrato protegido de liquidaciones v2."""

import os
import re
from datetime import date, timedelta

import pendulum
from airflow.providers.sftp.sensors.sftp import SFTPSensor
from airflow.sdk import Asset, dag, get_current_context, task, task_group
from airflow.timetables.assets import AssetOrTimeSchedule
from airflow.timetables.trigger import CronTriggerTimetable
from pe.axiz.pipelines.demo_schedules import enabled as demo_schedules
from pe.axiz.pipelines.taxonomy import tags

ARRIVAL = Asset("sftp.settlements.ready")
BRONZE = Asset("bronze.settlements")
CRON = CronTriggerTimetable("0 2 * * *", timezone="America/Lima")
SCHEDULE = {
    "scheduled": CRON,
    "event": [ARRIVAL],
    "hybrid": AssetOrTimeSchedule(timetable=CRON, assets=[ARRIVAL]),
}


@dag(
    dag_id="settlements_ingestion",
    schedule=SCHEDULE[os.getenv("SFTP_ROUTE_POLICY", "hybrid")],
    start_date=pendulum.datetime(2026, 1, 1, tz="America/Lima"),
    catchup=False,
    max_active_runs=1,
    tags=tags("P01"),
    doc_md="Cifra la captura v2 y emite Bronze sólo tras commit.",
    default_args={
        "owner": "payments_data",
        "pool": "light_io",
        "queue": "file_transfer",
        "execution_timeout": timedelta(minutes=4),
        "retries": 1,
        "retry_delay": timedelta(seconds=15),
    },
)
def settlements_ingestion():
    @task
    def resolve_window():
        ctx = get_current_context()
        return not bool(ctx.get("triggering_asset_events"))

    @task_group
    def receive(scheduled):
        @task
        def expected_path():
            conf = get_current_context()["dag_run"].conf or {}
            name = conf.get("expected_file")
            if name is None:
                return None
            pattern = r"settlements_([0-9]{8})_[a-zA-Z0-9-]{1,48}\.csv"
            match = re.fullmatch(pattern, name) if isinstance(name, str) else None
            if not match:
                raise ValueError("Nombre de liquidación esperada inválido")
            date.fromisoformat(match[1])
            return "/inbound/" + name

        @task.branch
        def select_wait(path):
            return "receive.wait_for_expected_file" if path else "receive.wait_ready"

        @task.sensor(mode="reschedule", poke_interval=60, timeout=3600, soft_fail=True)
        def wait_ready(is_scheduled, path=None):
            from pe.axiz.pipelines.jobs.python.ingestion.sftp_control import candidates
            from pe.axiz.pipelines.jobs.python.ingestion.sftp_runtime import db

            with db() as conn:
                if path:
                    return bool(candidates(conn, scheduled=True, path=path))
                return not is_scheduled or bool(candidates(conn, scheduled=True))

        @task(trigger_rule="none_failed_min_one_success")
        def discover_files(is_scheduled, path):
            from pe.axiz.pipelines.jobs.python.ingestion.sftp_control import candidates
            from pe.axiz.pipelines.jobs.python.ingestion.sftp_runtime import db

            with db() as conn:
                return candidates(conn, scheduled=is_scheduled, path=path)

        @task
        def revalidate_stability(ids):
            from pe.axiz.pipelines.jobs.python.ingestion.sftp_runtime import db, remote, stable

            with db() as conn, remote() as client:
                return stable(conn, client, ids)

        @task
        def claim_candidates(ids):
            from pe.axiz.pipelines.jobs.python.ingestion.sftp_control import claim
            from pe.axiz.pipelines.jobs.python.ingestion.sftp_runtime import db

            with db() as conn:
                return claim(conn, ids, get_current_context()["run_id"])

        @task
        def plan_batches(refs):
            if len(refs) > 32 or len({r["candidate"] for r in refs}) != len(refs):
                raise ValueError("Plan de captura inválido")
            return sorted(refs, key=lambda r: r["candidate"])

        @task
        def transfer_and_encrypt(ref):
            from pe.axiz.pipelines.jobs.python.ingestion.sftp_runtime import encrypt

            return encrypt(ref)

        path = expected_path()
        branch = select_wait(path)
        expected = SFTPSensor(
            task_id="wait_for_expected_file",
            path=path,
            sftp_conn_id="sftp_settlements",
            deferrable=True,
            poke_interval=10,
            timeout=60 if demo_schedules() else 3600,
        )
        ready = wait_ready(scheduled)
        stable_expected = wait_ready.override(task_id="wait_expected_stability")(scheduled, path)
        branch >> [expected, ready]
        expected >> stable_expected
        ids = discover_files(scheduled, path)
        [ready, stable_expected] >> ids
        refs = plan_batches(claim_candidates(revalidate_stability(ids)))
        return transfer_and_encrypt.expand(ref=refs)

    @task_group
    def validate(transfers):
        @task
        def verify_checksum(ref):
            from pe.axiz.pipelines.jobs.python.ingestion.sftp_runtime import verify_checksum

            return verify_checksum(ref)

        @task
        def extract_safe(ref):
            from pe.axiz.pipelines.jobs.python.ingestion.sftp_runtime import extract_safe

            return extract_safe(ref)

        @task
        def collect_manifests(results):
            return list(results)

        return collect_manifests(extract_safe.expand(ref=verify_checksum.expand(ref=transfers)))

    @task_group
    def publish(refs):
        @task
        def commit_bronze(inputs):
            from pe.axiz.pipelines.jobs.python.ingestion.protected import publish
            from pe.axiz.pipelines.jobs.python.ingestion.sftp_runtime import db, route

            with db() as conn:
                return publish(conn, route(), inputs)

        @task(outlets=[BRONZE])
        def emit_asset(batches):
            from airflow.sdk.exceptions import AirflowSkipException
            from pe.axiz.pipelines.jobs.python.ingestion.sftp_runtime import db

            if not batches:
                raise AirflowSkipException("Sin nuevas capturas")
            with db() as conn:
                for batch in batches:
                    if not conn.execute(
                        """
                        SELECT 1 FROM control.data_publication WHERE batch_id=%s AND dataset='settlements'
                        AND target_type='BRONZE' AND status='COMMITTED'
                    """,
                        (batch,),
                    ).fetchone():
                        raise ValueError("Falta la evidencia de publicación")
            return batches

        emit_asset(commit_bronze(refs))

    publish(validate(receive(resolve_window())))


settlements_ingestion()
