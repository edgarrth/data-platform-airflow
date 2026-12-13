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
    return {
        "baseline": str(first),
        "wrong_net": str(second),
        "results": 24,
        "net_pen": "310.00",
    }, approved_rows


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


def test_sftp_replacement():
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
        assert protected.rehash(conn, reader, route, "check", reserved) == {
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
