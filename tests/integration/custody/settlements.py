"""Prueba con tiempos de observación inyectados, SFTP y almacenamiento reales."""

import base64
import hashlib
import json
import os
import subprocess
from dataclasses import asdict
from datetime import date
from decimal import Decimal

import psycopg
import pytest
from dotenv import dotenv_values
from pe.axiz.data_engineering.security.crypto.keysets import KeyProvider, KeyUnavailable
from pe.axiz.pipelines.jobs.python.ingestion import protected
from pe.axiz.pipelines.jobs.python.ingestion import sftp_control as control
from pe.axiz.pipelines.jobs.python.processing import ledger
from pe.axiz.pipelines.jobs.python.processing.plans import settlement_publications
from pe.axiz.pipelines.jobs.python.processing.quality import Link, Reference
from pe.axiz.simulators.generator.settlements import scenario, source_csv

from infrastructure.init.crypto import directories, provision
from scripts.evidence import ROOT, record
from scripts.g0_custody import laboratory
from scripts.g0_rest import running_sources
from scripts.sftp_lab import connected, server

PATH = "/inbound/settlements_20260101_001.csv"
CATALOG = ROOT / "pipelines/quality/dimensions/settlements_six.yaml"


def check_plans(conn, s3, provider, version, route, baseline, revision):
    truth = {
        "s1": Reference(Decimal("102"), Decimal("2"), Decimal("110"), "PEN"),
        "s2": Reference(Decimal("204"), Decimal("4"), Decimal("200"), "PEN"),
    }
    links = {"s1": [Link("t1", "PEN", Decimal("10"))], "s2": [Link("t2", "PEN", Decimal("0"))]}

    def measure(batch, variant, keys=provider, previous=None):
        return ledger.check(
            conn,
            s3,
            batch,
            keys,
            version,
            CATALOG,
            truth,
            links,
            variant=variant,
            code_version="0.1.0",
            run_id=f"g0-{variant}",
            max_bytes=route.max_bytes,
            previous=previous,
        )

    first, status, rows = measure(baseline, "baseline")
    assert status == "APPROVED" and sum(r.net_amount for r in rows) == 310
    assert len(rows) == 2 and all(r.beneficiary_account_ciphertext for r in rows)
    approved_rows = rows
    assert measure(baseline, "baseline")[0] == first
    assert conn.execute(
        """SELECT count(*),bool_and(complete AND expected=observed),sum(observed)
        FROM ops_reporting.quality_coverage WHERE plan_id=%s""",
        (first,),
    ).fetchone() == (6, True, 8)
    second, status, rows = measure(revision, "wrong_net", previous=first)
    assert status == "BLOCKED" and not rows
    assert ledger.close(conn, second) == "BLOCKED"
    failures = conn.execute(
        "SELECT dimension FROM control.quality_result WHERE plan_id=%s AND status='FAIL'", (second,)
    ).fetchall()
    assert sorted(failures) == [("accuracy",), ("consistency",)]
    with pytest.raises(KeyUnavailable):
        measure(baseline, "missing_key", KeyProvider({}, {}))
    assert conn.execute(
        "SELECT count(*) FROM control.quality_result WHERE status='NOT_EVALUATED'"
    ).fetchone() == (8,)
    assert conn.execute(
        "SELECT count(*) FROM control.metadata_outbox WHERE event_type='QUALITY_RESULT'"
    ).fetchone() == (24,)
    with pytest.raises(psycopg.errors.RaiseException):
        conn.execute("UPDATE control.quality_result SET status='PASS' WHERE plan_id=%s", (second,))
    with pytest.raises(psycopg.errors.RaiseException):
        conn.execute(
            "UPDATE control.quality_evaluation_plan SET status='APPROVED' WHERE plan_id=%s",
            (second,),
        )
    empty, _ = ledger.freeze(
        conn, ledger.receipt(conn, baseline), CATALOG, "interrupted", {}, "0.1.0"
    )
    with pytest.raises(psycopg.errors.RaiseException):
        conn.execute(
            "UPDATE control.quality_evaluation_plan SET status='APPROVED',closed_at=now() WHERE plan_id=%s",
            (empty,),
        )
    assert ledger.close(conn, empty) == "BLOCKED"
    assert conn.execute(
        """SELECT count(*),sum(observed),bool_or(complete) FROM ops_reporting.quality_coverage
        WHERE plan_id=%s""",
        (empty,),
    ).fetchone() == (6, 0, False)
    third, status, _ = measure(baseline, "recovered", previous=second)
    assert third != first and status == "APPROVED"
    assert conn.execute(
        """SELECT count(recovery_evaluation_id) FROM ops_reporting.quality_findings
        WHERE plan_id=%s""",
        (second,),
    ).fetchone() == (2,)
    return {
        "baseline": str(first),
        "wrong_net": str(second),
        "recovered": str(third),
        "results": 32,
        "net_pen": "310.00",
    }, approved_rows


def check_incident(conn, blocked, approved):
    incident, recovery = conn.execute(
        """SELECT evaluation_id,recovery_evaluation_id
        FROM ops_reporting.quality_findings WHERE plan_id=%s AND dimension='accuracy'""",
        (blocked,),
    ).fetchone()
    query = "SELECT incident_status,assigned_by,resolved_by FROM ops_reporting.quality_traceability WHERE incident_id=%s"
    resolve = """INSERT INTO control.incident_resolution(incident_id,recovery_evaluation_id,root_cause,corrective_action_ref)
            VALUES (%s,%s,'Neto inconsistente en el archivo de prueba',%s)"""
    assert conn.execute(query, (incident,)).fetchone() == ("OPEN", None, None)
    conn.execute("CREATE ROLE test_steward IN ROLE quality_steward,quality_owner")
    conn.execute("CREATE ROLE test_owner IN ROLE quality_owner")
    try:
        conn.execute("SET SESSION AUTHORIZATION test_steward")
        conn.execute(
            """INSERT INTO control.incident_assignment(incident_id,incident_assignee_ref,severity,
            observed_business_impact,target_resolution_at) VALUES (%s,'finance_data','HIGH',
            'Publicación bloqueada en el laboratorio',clock_timestamp()+interval '1 day')""",
            (incident,),
        )
        assert conn.execute(query, (incident,)).fetchone() == ("ASSIGNED", "test_steward", None)
        with pytest.raises(psycopg.errors.RaiseException):
            conn.execute(resolve, (incident, recovery, str(approved)))
        conn.execute("RESET SESSION AUTHORIZATION")
        conn.execute("SET SESSION AUTHORIZATION test_owner")
        with pytest.raises(psycopg.errors.RaiseException):
            conn.execute(resolve, (incident, incident, str(approved)))
        conn.execute(resolve, (incident, recovery, str(approved)))
        assert conn.execute(query, (incident,)).fetchone() == (
            "RESOLVED",
            "test_steward",
            "test_owner",
        )
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute("DELETE FROM control.incident_resolution")
    finally:
        conn.execute("RESET SESSION AUTHORIZATION")


def stabilize(conn, sftp, route):
    control.discover(conn, sftp, route)
    for _ in range(2):
        conn.execute("""
            UPDATE control.sftp_observation SET first_seen_at=first_seen_at-interval '61s',
                last_changed_at=last_changed_at-interval '61s',last_counted_at=last_counted_at-interval '61s',
                last_observed_at=last_observed_at-interval '61s' WHERE current_generation
        """)
        control.discover(conn, sftp, route)
    assert control.pending_signals(conn, reserve=True) == 1
    assert not control.pending_signals(conn)
    return control.candidates(conn, scheduled=False)


def upload(producer, data):
    with producer.open(PATH, "wb") as remote:
        remote.write(data)
    producer.utime(PATH, (1767243600, 1767243600))


def test_sftp_replacement(monkeypatch):
    route = control.Route.load(
        ROOT / "infrastructure/config/sftp/ingestion.yaml", dotenv_values(ROOT / ".env.example")
    )
    with (
        laboratory() as lab,
        lab.connection("platform_control") as conn,
        lab.connection("warehouse") as warehouse,
        running_sources(lab, conn, warehouse) as (s3, _, _, _),
        server(lab.private) as key,
        connected(lab.private, "collector", key) as reader,
        connected(lab.private, "depositor", key) as producer,
    ):
        registry = provision(conn, warehouse, lab.project, lab.root)
        provider = KeyProvider(directories(lab.root), registry.approved)
        original = source_csv(scenario(), date(2026, 1, 1))
        changed = source_csv(scenario(), date(2026, 1, 1), changes={"s1": {"net_amount": "111.00"}})
        assert len(changed) == len(original) and changed != original
        upload(producer, original)
        before = protected.remote(reader, PATH)
        ids = stabilize(conn, reader, route)
        [ref] = control.claim(conn, ids, "owner")
        assert not control.claim(conn, ids, "competitor")
        with pytest.raises(ValueError):
            protected.transfer(
                conn, reader, s3, provider, registry.active, route, {**ref, "fence": 0}
            )
        protected.transfer(conn, reader, s3, provider, registry.active, route, ref)
        assert protected.publish(conn, route, [ref]) == ids
        assert protected.publish(conn, route, [ref]) == ids
        receipt = protected.pending(conn, ref)
        assert receipt["original_sha256"] == hashlib.sha256(original).digest()
        assert receipt["original_sha256"] != receipt["object_sha256"]
        upload(producer, changed)
        assert before == protected.remote(reader, PATH)
        control.discover(conn, reader, route)
        assert not control.pending_signals(conn)
        conn.execute("UPDATE control.sftp_observation SET rehash_due_at=now()-interval '1s'")
        reserved = control.rehash_due(conn, route, "check")
        assert not control.rehash_due(conn, route, "competitor")
        reread = protected.reread

        def expire_during_read(sftp, row, settings):
            result = reread(sftp, row, settings)
            conn.execute(
                "UPDATE control.sftp_observation SET lease_until=clock_timestamp()-interval '1s'"
                " WHERE candidate_id=%s",
                (row["candidate_id"],),
            )
            return result

        with monkeypatch.context() as fault:
            fault.setattr(protected, "reread", expire_during_read)
            assert protected.rehash(conn, reader, route, "check", reserved) == {
                "verified": 0,
                "changed": 0,
            }
        assert conn.execute(
            "SELECT count(*) FROM control.sftp_observation WHERE current_generation AND status='RAW_COMMITTED'"
        ).fetchone() == (1,)
        assert control.rehash_due(conn, route, "competitor") == reserved
        assert protected.rehash(conn, reader, route, "check", reserved) == {
            "verified": 0,
            "changed": 0,
        }
        assert protected.rehash(conn, reader, route, "competitor", reserved) == {
            "verified": 0,
            "changed": 1,
        }
        updated = stabilize(conn, reader, route)
        assert ids != updated
        [second] = control.claim(conn, updated, "revision")
        protected.transfer(conn, reader, s3, provider, registry.active, route, second)
        assert protected.publish(conn, route, [second]) == updated
        assert conn.execute("SELECT count(*) FROM control.sftp_capture").fetchone() == (2,)
        quality, approved_rows = check_plans(
            conn, s3, provider, registry.active, route, ids[0], updated[0]
        )
        with lab.connection("platform_control", admin=True) as admin:
            check_incident(admin, quality["wrong_net"], quality["recovered"])
            permit = """INSERT INTO control.settlement_source_revision
                        (capture_id,previous_quality_plan_id,variant)
                        VALUES (%s,%s,'wrong_net')"""
            with pytest.raises(psycopg.errors.InsufficientPrivilege), admin.transaction():
                admin.execute("SET LOCAL SESSION AUTHORIZATION ingest")
                admin.execute(permit, (updated[0], quality["baseline"]))
            with pytest.raises(psycopg.errors.RaiseException), admin.transaction():
                admin.execute("SET LOCAL SESSION AUTHORIZATION quality_owner")
                admin.execute(permit, (ids[0], quality["wrong_net"]))
            with admin.transaction():
                admin.execute("SET LOCAL SESSION AUTHORIZATION quality_owner")
                admin.execute(permit, (updated[0], quality["baseline"]))
            [current] = settlement_publications(admin)
            assert current["batch"] == str(updated[0])
            assert current["previous_quality_plan"] == quality["baseline"]
            assert current["variant"] == "wrong_net"
        protected.check_object(
            s3,
            receipt["object_uri"].removeprefix("s3://bronze/"),
            receipt["object_bytes"],
            receipt["object_sha256"],
            route,
        )
    if engine := os.environ.get("G0_SILVER_PYTHON"):
        payload = [
            {
                **asdict(r),
                "beneficiary_account_ciphertext": base64.b64encode(
                    r.beneficiary_account_ciphertext
                ).decode(),
            }
            for r in approved_rows
        ]
        subprocess.run(
            [engine, "-m", "scripts.lakehouse.silver"],
            text=True,
            input=json.dumps(payload, default=str),
            check=True,
            timeout=340,
            env={
                **os.environ,
                "PYTHONPATH": str(ROOT / "pipelines/src"),
                "SPARK_LOCAL_IP": "127.0.0.1",
                "AWS_EC2_METADATA_DISABLED": "true",
                "PYSPARK_PYTHON": engine,
            },
        )
    record(
        "sftp-revision",
        {
            "scope": "injected_observation_times_real_sftp_and_rustfs",
            "status": "PASS",
            "same_stat": True,
            "captures": 2,
            "prior_ciphertext_intact": True,
            "quality": quality,
        },
    )
