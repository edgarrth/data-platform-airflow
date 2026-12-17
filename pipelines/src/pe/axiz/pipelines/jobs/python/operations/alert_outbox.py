"""Entrega idempotente al receptor local. El correo corresponde a Grafana."""

from datetime import UTC, datetime

import httpx
import psycopg
from psycopg.types.json import Jsonb

from ...spark.runtime import ROOT, config
from .policy import EVENT_TYPES

RECEIVER = "http://source-api:8000/lab/ops/alerts"


def enqueue(
    db,
    event,
    reason,
    mesh,
    dag,
    run,
    url,
    policy,
    audit=None,
    *,
    callback=None,
    source="AIRFLOW_API",
    expectation=None,
):
    occurred = db.execute(
        "SELECT created_at FROM control.alert_event WHERE event_id=%s", (event,)
    ).fetchone()[0]
    payload = dict(
        alert_id=str(event),
        dedup_key=str(event),
        event_type=EVENT_TYPES[reason],
        severity=(
            policy.task_settings(dag, callback["task_id"]) if callback else policy.effective[dag]
        )["severity"],
        mesh_id=mesh,
        dag_id=dag,
        run_id=run,
        error_code=reason,
        airflow_url=url,
        policy_version=policy.version,
        policy_sha256=policy.sha256,
        occurred_at=occurred.astimezone(UTC).isoformat(),
        source=source,
    )
    if audit is not None:
        payload["airflow_audit"] = audit
        payload["source"] = "AIRFLOW_AUDIT"
    if callback is not None:
        payload.update(callback)
    if expectation is not None:
        payload.update(expectation)
    db.execute(
        """INSERT INTO control.alert_outbox(alert_id,payload,payload_sha256)
           SELECT %s, payload, sha256(convert_to(payload::text,'UTF8'))
           FROM (VALUES (%s::jsonb)) AS body(payload) ON CONFLICT(alert_id) DO NOTHING""",
        (event, Jsonb(payload)),
    )


def claim(db):
    return db.execute("SELECT * FROM control.claim_alert_delivery()").fetchall()


def failure(db, event, token, error):
    return db.execute(
        "SELECT control.fail_alert_delivery(%s,%s,%s)", (event, token, error)
    ).fetchone()[0]


def send(api, event, sha, token):
    message = dict(alert_id=str(event), payload_sha256=sha.hex())
    try:
        response = api.post(RECEIVER, json=message, headers={"X-Alert-Reservation": str(token)})
        if not response.is_success:
            return "RECEIVER_HTTP_" + str(response.status_code)
        ack = response.json()
        received = datetime.fromisoformat(ack["received_at"])
        if received.utcoffset() is None or any(ack.get(k) != v for k, v in message.items()):
            return "INVALID_ACK"
    except httpx.HTTPError:
        return "RECEIVER_UNAVAILABLE"
    except (KeyError, TypeError, ValueError):
        return "INVALID_ACK"
    return None


def deliver(db, api):
    if not db.autocommit:
        raise ValueError("El despachador requiere transacciones breves")
    confirmed = db.execute("SELECT control.reconcile_alert_delivery()").fetchone()[0]
    items = claim(db)
    failures = sum(
        failure(db, event, token, send(api, event, sha, token) or "DELIVERY_UNCONFIRMED")
        for event, sha, token in items
    )
    confirmed += db.execute("SELECT control.reconcile_alert_delivery()").fetchone()[0]
    return dict(claimed=len(items), confirmed=confirmed, failed_attempts=failures)


def dispatch():
    secret = (ROOT / "ops_alert_token").read_text().strip()
    if len(secret) < 32:
        raise ValueError("Identidad de entrega de alertas no configurada")
    params = config("PG_PLATFORM_CONTROL")
    with (
        psycopg.connect(
            host=params["host"],
            dbname=params["schema"],
            user="alert_dispatcher",
            password=(ROOT / "alert_dispatcher").read_text().strip(),
            application_name="operations-dispatcher",
            connect_timeout=5,
            autocommit=True,
        ) as db,
        httpx.Client(
            headers={"Authorization": "Bearer " + secret}, timeout=5, trust_env=False
        ) as api,
    ):
        return deliver(db, api)
