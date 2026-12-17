"""Vigila la conciliación P15 desde sus publicaciones Silver y la API de Airflow."""

from datetime import timedelta
from uuid import NAMESPACE_URL, uuid5

from .alert_outbox import enqueue

DAG = "financial_reconciliation"
REASONS = ("INPUT_OVERDUE", "EXPECTED_RUN_MISSING")


def expectation(db, history, now, grace):
    row = db.execute("""
        WITH cuts AS (
            SELECT DISTINCT ON (p.dataset) p.dataset, p.plan_id, p.inputs, c.snapshots, c.emitted_at
            FROM control.silver_plan p JOIN control.silver_commit c USING(plan_id)
            WHERE p.dataset IN ('payments','settlements') ORDER BY p.dataset,p.revision DESC
        )
        SELECT p.plan_id::text,p.emitted_at,p.inputs ? 'historical_request',
               s.plan_id::text,s.emitted_at,
               p.snapshots->>'payments'=s.inputs->'snapshots'->>'payments',
               r.reconciliation_id,r.outcome,r.emitted_at
        FROM cuts p LEFT JOIN cuts s ON s.dataset='settlements'
        LEFT JOIN control.financial_reconciliation r ON (r.payments,r.settlements)=(p.plan_id,s.plan_id)
        WHERE p.dataset='payments'
    """).fetchone()
    if not row or not row[1] or row[2]:
        return None
    payments, payment_at, _, settlements, settlement_at, matching, result, outcome, emitted = row
    if not matching or not settlement_at:
        return dict(
            key=payments,
            reason="INPUT_OVERDUE",
            status="WAITING_INPUT",
            at=payment_at + timedelta(minutes=grace),
            cut={"payments": payments},
        )
    cut = {"payments": payments, "settlements": settlements}
    due = max(payment_at, settlement_at) + timedelta(minutes=grace)
    runs = [item for item in history if item.get("financial_cut") == cut]
    if emitted:
        status = "SUCCEEDED"
    elif outcome == "FAIL" or any(item["state"] == "failed" for item in runs):
        status = "BLOCKED"
    elif result or runs:
        status = "RUNNING"
    else:
        status = "LATE" if now >= due else "READY"
    return dict(
        key=f"{payments}/{settlements}",
        reason="EXPECTED_RUN_MISSING",
        status=status,
        at=due,
        cut=cut,
    )


def reconcile(db, policy, metadata, now):
    if (
        not metadata
        or metadata.get("paused", True)
        or any(
            issue in metadata.get("issues", ())
            for issue in ("RUN_HISTORY_UNAVAILABLE", "FINANCIAL_CUT_UNAVAILABLE", "STALE_DAG")
        )
    ):
        return None
    settings = policy.effective[DAG]
    target = expectation(
        db,
        metadata["history"],
        now,
        settings.get("input_grace_minutes", settings["expected_finish_minutes"]),
    )
    if not target:
        return None
    reason, key = target["reason"], target["key"]
    incident = uuid5(NAMESPACE_URL, f"{DAG}/{reason}/{key}")
    outstanding = target["status"] in {"WAITING_INPUT", "READY", "LATE"}
    db.execute(
        """UPDATE control.alert_event SET resolved_at=%s
           WHERE dag_id=%s AND reason=ANY(%s) AND run_id IS NULL AND resolved_at IS NULL
             AND (event_id<>%s OR NOT %s)""",
        (now, DAG, list(REASONS), incident, outstanding),
    )
    alert = None
    if outstanding and now >= target["at"] and settings["enabled"] and reason in settings["events"]:
        alert = db.execute(
            """INSERT INTO control.alert_event(event_id,dag_id,reason,expected_at,expectation_key)
               VALUES(%s,%s,%s,%s,%s) ON CONFLICT(event_id) DO NOTHING RETURNING event_id""",
            (incident, DAG, reason, target["at"], key),
        ).fetchone()
    if alert:
        enqueue(
            db,
            incident,
            reason,
            metadata["meshes"][0],
            DAG,
            None,
            metadata["url"],
            policy,
            source="CONTROL_LEDGER",
            expectation=dict(
                expected_at=target["at"].isoformat(), observed_at=now.isoformat(), cut=target["cut"]
            ),
        )
    return {
        "reason": reason,
        "status": target["status"],
        "expected_at": target["at"].isoformat(),
        "cut": target["cut"],
        "alert_id": str(incident) if alert else None,
    }
