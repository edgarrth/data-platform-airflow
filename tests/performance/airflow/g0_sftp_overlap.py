"""DAG manual y aislado de G0. Mantener fuera del bundle de negocio."""

from datetime import UTC, datetime, timedelta

from airflow.sdk import dag, task


@dag(
    dag_id="g0_sftp_overlap",
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=2,
    tags=["g0", "sftp"],
    default_args={"execution_timeout": timedelta(seconds=90), "retries": 0},
)
def probe():
    """El ensayo debe fallar si dos lecturas correctas se ejecutan en serie."""

    @task(pool="light_io", queue="file_transfer", multiple_outputs=False)
    def transfer():
        from airflow.providers.sftp.hooks.sftp import SFTPHook
        from airflow.sdk import Connection
        from pe.axiz.data_engineering.airflow.sftp_probe import (
            REMOTE_FIXTURE,
            check_host_policy,
            timed_read,
        )

        connection_id = "sftp_source"
        check_host_policy(Connection.get(connection_id).extra_dejson)
        hook = SFTPHook(ssh_conn_id=connection_id, conn_timeout=10)
        with hook.get_managed_conn() as client:
            client.get_channel().settimeout(30)
            with client.open(REMOTE_FIXTURE, "rb") as stream:
                return timed_read(stream)

    @task(pool="light_io", queue="python")
    def verify(left, right):
        from pe.axiz.data_engineering.airflow.sftp_probe import overlap_ns

        elapsed = overlap_ns(left, right)
        print(f"g0_overlap_ns={elapsed}")
        return elapsed

    verify(transfer.override(task_id="read_first")(), transfer.override(task_id="read_second")())


probe()
