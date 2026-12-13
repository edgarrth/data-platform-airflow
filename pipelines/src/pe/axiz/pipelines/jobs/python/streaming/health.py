"""Sondas finitas de los motores. No escribe offsets ni reinicia conectores."""

from time import time

import requests
from psycopg.types.json import Jsonb

from .flink_health import probe


def fetch(url):
    response = requests.get(url, timeout=10)
    response.raise_for_status()
    return response.json()


def observe(db, name, healthy, details):
    db.execute(
        "INSERT INTO control.component_observation(component,healthy,details) VALUES (%s,%s,%s)",
        (name, healthy, Jsonb(details)),
    )
    return {"component": name, "healthy": healthy, "details": details}


def reconcile(db, details):
    """No retroceder por sondeos tardíos ni interferir con una orden de F01."""
    for job in details["jobs"]:
        if not job["healthy"]:
            continue
        db.execute(
            """UPDATE control.flink_job SET checkpoint_path=%s
               WHERE job_key=%s AND generation=%s AND job_id=%s AND state='RUNNING'
                 AND owner IS NULL AND COALESCE(
                   substring(checkpoint_path from '/chk-([0-9]+)$')::bigint, -1
                 ) < %s""",
            (
                job["checkpoint_path"],
                job["job"],
                job["generation"],
                job["job_id"],
                job["checkpoint_id"],
            ),
        )


def inspect(db, name):
    try:
        if name == "spark":
            row = db.execute(
                """SELECT last_seen>clock_timestamp()-interval '120 seconds',details FROM control.engine_heartbeat WHERE engine='spark'"""
            ).fetchone()
            return observe(
                db, name, bool(row and row[0] and row[1]["running"]), row[1] if row else {}
            )
        if name == "flink":
            expected = db.execute(
                "SELECT job_key,generation,job_id,state,model_release FROM control.flink_job ORDER BY job_key"
            ).fetchall()
            healthy, details = probe(expected, fetch, time)
            with db.transaction():
                reconcile(db, details)
                return observe(db, name, healthy, details)
        if name not in ("postgresql", "mongodb"):
            raise ValueError("Componente no permitido")
        url = "http://kafka-connect:8083/connectors/edep-" + name
        result = fetch(url + "/status")
        states = [s["state"] for s in (result["connector"], *result["tasks"])]
        offsets = fetch(url + "/offsets")["offsets"]
        count = db.execute(
            "SELECT coalesce(sum(record_count),0)::bigint FROM control.stream_window WHERE dataset LIKE %s",
            ("cdc.pg.%" if name == "postgresql" else "cdc.mongo.%",),
        ).fetchone()[0]
        return observe(
            db,
            name,
            states == ["RUNNING", "RUNNING"] and bool(offsets) and count > 0,
            {"states": states, "partitions": len(offsets), "records": count},
        )
    except requests.RequestException:
        return observe(db, name, False, {"code": "PROBE_FAILED"})
