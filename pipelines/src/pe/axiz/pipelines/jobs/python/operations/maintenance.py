"""Ejecución acotada y auditable de P18, P19 y P20."""

from datetime import datetime, timedelta
from itertools import pairwise
from uuid import UUID

from ..processing.delivery import obligations, pending, reader
from .reports import record


def plan(db, conf):
    if (
        set(conf) - {"request_id", "start", "end", "dataset", "mode"}
        or conf.get("dataset", "authorizations") != "authorizations"
        or conf.get("mode", "dry_run") not in ("dry_run", "replay")
    ):
        raise ValueError("Solicitud histórica inválida")
    dry = conf.get("mode", "dry_run") == "dry_run"
    if dry and not set(conf) & {"start", "end", "request_id"}:
        return dict(
            dry_run=True,
            windows=db.execute(
                "SELECT count(*) FROM control.poll_history WHERE interval_start IS NOT NULL AND mode='incremental'"
            ).fetchone()[0],
        )
    start, end = (datetime.fromisoformat(conf[k]) for k in ("start", "end"))
    if not start.tzinfo or not end.tzinfo or not timedelta(0) < end - start <= timedelta(days=31):
        raise ValueError("Rango inválido")
    if dry:
        return dict(
            dry_run=True,
            windows=db.execute(
                "SELECT count(*) FROM control.poll_history WHERE interval_start>=%s AND interval_end<=%s AND mode='incremental'",
                (start, end),
            ).fetchone()[0],
        )
    request = UUID(conf["request_id"])
    windows = db.execute(
        """SELECT interval_start,interval_end FROM control.replay_input WHERE request_id=%s
       AND interval_start>=%s AND interval_end<=%s ORDER BY interval_start LIMIT 513""",
        (request, start, end),
    ).fetchall()
    if (
        not windows
        or len(windows) > 512
        or windows[0][0] != start
        or windows[-1][1] != end
        or any(a[1] != b[0] for a, b in pairwise(windows))
    ):
        raise ValueError("No hay autorización continua para el intervalo")
    return dict(
        dry_run=False,
        windows=[
            dict(request_id=str(request), start=a.isoformat(), end=b.isoformat())
            for a, b in windows
        ],
    )


def replay(db, run, request, *, process="P18"):
    from ..ingestion.poll_runtime import historical

    if request["dry_run"]:
        return request
    completed = []
    for window in request["windows"]:
        original = historical("verify", window)
        copy = historical("replay", window, original)
        completed.append(historical("record", window, copy))
    return record(db, process, run, dict(mode="isolated", batches=completed))


def inventory(db):
    rows = db.execute("""SELECT (SELECT count(*) FROM control.data_batch WHERE lease_until<clock_timestamp() AND state<>'COMMITTED'),
      (SELECT count(*) FROM control.sftp_observation WHERE status='CLAIMED' AND lease_until<clock_timestamp()),
      (SELECT count(*) FROM control.transport_outbox WHERE dispatched_at IS NULL AND quarantined_at IS NULL),
      (SELECT count(*) FROM control.silver_plan p LEFT JOIN control.silver_commit c USING(plan_id) WHERE c.plan_id IS NULL),
      (SELECT count(*) FROM control.metadata_outbox WHERE status IN ('PENDING','RETRY')),
      (SELECT count(*) FROM control.operation_report WHERE process='P19' AND results->>'dry_run'='true' AND observed_at<clock_timestamp()-interval '90 days'),
      (SELECT count(*) FROM control.delivery_registry WHERE state<>'DELIVERED')""").fetchone()
    return dict(
        zip(
            (
                "expired_batches",
                "expired_sftp",
                "pending_windows",
                "pending_silver",
                "metadata_backlog",
                "expired_reports",
                "open_deliveries",
            ),
            rows,
            strict=True,
        )
    )


def maintain(db, run, conf):
    from . import retention as maintenance_retention
    from .staging import SCOPE, retention

    if conf.get("scope") in maintenance_retention.SCOPES:
        return maintenance_retention.execute(db, run, conf)

    if conf.get("scope") == SCOPE:
        return retention(db, run, conf)
    if set(conf) - {"approval_id", "dry_run"} or type(conf.get("dry_run", True)) is not bool:
        raise ValueError("Solicitud de retención inválida")
    with db.transaction():
        db.execute("SELECT pg_advisory_xact_lock(hashtextextended('edep.retention',0))")
        prior = db.execute(
            "SELECT results FROM control.operation_report WHERE process='P19' AND run_id=%s", (run,)
        ).fetchone()
        if prior:
            return prior[0]
        dry = conf.get("dry_run", True)
        report = dict(inventory=inventory(db), dry_run=dry, deleted=0, scope="LAB_REPORTS")
        if not dry:
            key = UUID(conf["approval_id"])
            report.update(
                deleted=db.execute("SELECT control.apply_retention(%s)", (key,)).fetchone()[0],
                approval_id=str(key),
            )
        return record(db, "P19", run, report)


def recover(db, run):
    with db.transaction(), reader() as target:
        db.execute("SELECT pg_advisory_xact_lock(hashtextextended('edep.recovery',0))")
        before = inventory(db)
        db.execute("""UPDATE control.sftp_observation SET status='OBSERVED',claim_owner=NULL,attempt_id=NULL,
           lease_until=NULL,fence_version=fence_version+1,stable_observation_count=1,updated_at=clock_timestamp()
           WHERE current_generation AND status='CLAIMED' AND lease_until<clock_timestamp()
           AND NOT EXISTS(SELECT FROM control.sftp_pending p WHERE p.candidate_id=sftp_observation.candidate_id AND p.attempt_id=sftp_observation.attempt_id)""")
        rows = obligations(db, target)
        conflicts = set()
        unresolved = list(pending(db, rows, conflicts=conflicts))
        return record(
            db,
            "P20",
            run,
            dict(
                before=before,
                after=inventory(db),
                reconciled=len(rows),
                pending=len(unresolved),
                delivery_conflicts=len(conflicts),
            ),
        )
