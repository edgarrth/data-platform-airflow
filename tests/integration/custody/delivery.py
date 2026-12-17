"""Colas por receptor y recuperación de acuses con PostgreSQL, RustFS y OpenSSH."""

import csv
import gzip
import hashlib
import io
import secrets
from contextlib import contextmanager
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import psycopg
import pytest
from pe.axiz.pipelines.jobs.python.processing import activation, delivery
from psycopg import sql

from infrastructure.init.migrate import migrate
from scripts.authorize_delivery import authorize
from scripts.evidence import ROOT
from scripts.g0_custody import laboratory
from scripts.sftp_lab import connected, server
from tests.integration.streaming.retention import storage

__all__ = ["storage"]


@contextmanager
def delivery_operator(admin):
    password = secrets.token_urlsafe(24)
    verifier = admin.pgconn.encrypt_password(
        password.encode(), b"delivery_operator", b"scram-sha-256"
    )
    admin.execute(
        sql.SQL("CREATE ROLE delivery_operator LOGIN PASSWORD {}").format(
            sql.Literal(verifier.decode())
        )
    )
    admin.execute("GRANT USAGE ON SCHEMA control TO ingest")
    admin.execute((ROOT / "infrastructure/init/delivery_privileges.sql").read_text())
    with psycopg.connect(
        host=admin.info.host,
        port=admin.info.port,
        dbname="platform_control",
        user="delivery_operator",
        password=password,
        connect_timeout=5,
        autocommit=True,
    ) as db:
        yield db


def publish(warehouse, version, start, end, net=100):
    with warehouse.transaction():
        warehouse.execute(
            "INSERT INTO ops.publication_ledger(publication_id,release_id,checksum) VALUES (%s,%s,%s)",
            (version, str(version), b"f" * 32),
        )
        warehouse.execute(
            """INSERT INTO ops.gold_release(release_id,publication_id,snapshots,counts,status,activated_at,checksum)
               VALUES (%s,%s,'{}','{}','STAGED',NULL,%s)""",
            (version, version, b"f" * 32),
        )
        warehouse.execute("SELECT ops.ensure_gold_partition(%s)", (version,))
        warehouse.execute(
            """
            INSERT INTO gold_store.fct_settlements(
                gold_release_id,settlement_id,transaction_id,business_date,currency,gross_amount,
                fee,net_amount,beneficiary_account_ciphertext,beneficiary_account_masked,
                crypto_record_version,crypto_profile_version,crypto_contract_version,crypto_keyset_ref,
                crypto_keyset_version,merchant_id,included_adjustment_total,post_adjustment_total,
                adjustment_total,net_expected,net_current
            ) VALUES (%s,'fixture-settlement','fixture-transaction',%s,'PEN',%s,0,%s,%s,
                      'SYN-ACCT-********','1','1','2','settlements_field','v0001','fixture-merchant',
                      0,0,0,%s,%s)
            """,
            (str(version), start, net, net, b"synthetic-ciphertext", net, net),
        )
        warehouse.execute(
            "UPDATE ops.gold_release SET status='CERTIFIED',activated_at=clock_timestamp() WHERE release_id=%s",
            (version,),
        )
        warehouse.execute(
            """INSERT INTO ops.active_release(dataset,release_id,publication_id) VALUES ('payments',%s,%s)
               ON CONFLICT(dataset) DO UPDATE SET release_id=excluded.release_id,publication_id=excluded.publication_id""",
            (str(version), version),
        )
        activation.queue_deliveries(warehouse, version, start, end)


def bind_candidate(control, version):
    payment, settlement, reconciliation = uuid4(), uuid4(), uuid4()
    for plan, dataset in ((payment, "payments"), (settlement, "settlements")):
        checksum = hashlib.sha256(plan.bytes).digest()
        control.execute(
            "INSERT INTO control.silver_plan(plan_id,dataset,inputs,input_hash) VALUES (%s,%s,'{}',%s)",
            (plan, dataset, checksum),
        )
        control.execute(
            "INSERT INTO control.silver_commit(plan_id,snapshots,counts,checksum) VALUES (%s,'{}','{}',%s)",
            (plan, checksum),
        )
    control.execute(
        """INSERT INTO control.financial_reconciliation(reconciliation_id,payments,settlements,results,outcome)
           VALUES (%s,%s,%s,'{}','PASS')""",
        (reconciliation, payment, settlement),
    )
    control.execute(
        "INSERT INTO control.gold_candidate(release_id,reconciliation_id,silver,input_hash) VALUES (%s,%s,'{}',%s)",
        (version, reconciliation, hashlib.sha256(version.bytes).digest()),
    )


def test_postgres_keeps_revision_order_for_each_enabled_receiver(tmp_path):
    a, b = uuid4(), uuid4()
    start, end = date(2026, 1, 1), date(2026, 1, 2)
    with (
        laboratory() as lab,
        lab.connection("warehouse") as warehouse,
        lab.connection("platform_control") as control,
    ):
        migrate(warehouse)
        migrate(control)
        publish(warehouse, a, start, end)
        warehouse.execute(
            "INSERT INTO ops.delivery_target VALUES ('receiver_b','baseline','settlements','1',true)"
        )
        publish(warehouse, b, start, end)
        query = "SELECT target_id,revision,publication_id FROM delivery.obligation ORDER BY target_id,revision"
        assert warehouse.execute(query).fetchall() == [
            ("receiver_b", 1, b),
            ("sftp_out", 1, a),
            ("sftp_out", 2, b),
        ]
        for version in (a, b):
            bind_candidate(control, version)
        activation.reconcile(control, warehouse, a)
        activation.reconcile(control, warehouse, b)
        registry = delivery.obligations(control, warehouse)
        delivery.obligations(control, warehouse)
        assert control.execute("SELECT count(*) FROM control.release_delivery").fetchone() == (3,)
        control.execute(
            """INSERT INTO control.delivery_registry(publication_id,target_id,artifact,remote_path,size_bytes,checksum,row_count,state)
               VALUES (%s,'sftp_out','immutable','/outbound/test.csv.gz',1,%s,1,'PREPARED')""",
            (a, b"x" * 32),
        )
        control.execute(
            "UPDATE control.delivery_registry SET state='CONFLICT' WHERE publication_id=%s",
            (a,),
        )
        blocked = set()
        assert [row[:2] for row in delivery.pending(control, registry, conflicts=blocked)] == [
            (b, "receiver_b"),
        ]
        assert blocked == {(a, "sftp_out")}
        evidence = tmp_path / "conflict.json"
        evidence.write_text('{"cause":"FIXTURE_HASH_MISMATCH"}')
        reason = "Contraste de recepción completado"
        with (
            lab.connection("platform_control", admin=True) as admin,
            delivery_operator(admin) as operator,
        ):
            with admin.transaction(force_rollback=True):
                admin.execute("SET LOCAL ROLE ingest")
                with pytest.raises(psycopg.errors.InsufficientPrivilege):
                    authorize(admin, a, "sftp_out", 0, reason, evidence)
                for attempt in (
                    "UPDATE control.delivery_registry SET state='PREPARED' WHERE state='CONFLICT'",
                    "UPDATE control.delivery_registry SET state='DELIVERED',acknowledged_at=now() WHERE state='CONFLICT'",
                ):
                    with pytest.raises(psycopg.errors.CheckViolation), admin.transaction():
                        admin.execute(attempt)
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                operator.execute("UPDATE control.delivery_registry SET state='PREPARED'")
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                operator.execute("SELECT artifact FROM control.delivery_registry")
            assert authorize(operator, a, "sftp_out", 0, reason, evidence) == 1
            with pytest.raises(psycopg.errors.RaiseException):
                authorize(operator, a, "sftp_out", 0, reason, evidence)
        state = control.execute(
            """SELECT state,remote_path,checksum,fencing_token FROM control.delivery_registry
               WHERE publication_id=%s AND target_id='sftp_out'""",
            (a,),
        ).fetchone()
        assert state == ("PREPARED", "/outbound/test_retransmission_1.csv.gz", b"x" * 32, 1)
        audit = control.execute(
            "SELECT actor,previous_path,evidence_sha256 FROM control.delivery_retransmission"
        ).fetchone()
        assert audit == (
            "delivery_operator",
            "/outbound/test.csv.gz",
            hashlib.sha256(evidence.read_bytes()).digest(),
        )
        assert [row[:2] for row in delivery.pending(control, registry)] == [
            (b, "receiver_b"),
            (a, "sftp_out"),
        ]


def test_remote_retry_conflict_does_not_overwrite_any_receiver(storage, monkeypatch):
    storage.create_bucket(Bucket="artifacts")
    key = "delivery-test/" + uuid4().hex
    payload = b"revision certificada sintetica"
    storage.put_object(Bucket="artifacts", Key=key, Body=payload, IfNoneMatch="*")
    signature = hashlib.sha256(payload).digest()
    with TemporaryDirectory(prefix="edep-delivery-", dir=ROOT / ".secrets") as directory:
        private = Path(directory)
        with server(private) as host:
            with connected(private, "depositor", host) as client:
                a = "/inbound/receiver_a"
                b = "/inbound/receiver_b"
                for path in (a, b):
                    delivery.ensure_directory(client, path)
                    delivery.ensure_directory(client, path)
                row = (key, f"{a}/r1.csv.gz", len(payload), signature, 1)
                rename = client.rename

                def interrupt(temporary, final):
                    rename(temporary, final)
                    raise InterruptedError("Interrupción posterior al rename")

                with monkeypatch.context() as fault:
                    fault.setattr(client, "rename", interrupt)
                    with pytest.raises(InterruptedError):
                        delivery.transfer(storage, client, row)

            with connected(private, "depositor", host) as client:
                assert delivery.transfer(storage, client, row) == "RECOVERED"
                with pytest.raises(delivery.Conflict, match="Hash"):
                    delivery.transfer(storage, client, (*row[:3], b"x" * 32, 1))
                assert (
                    delivery.transfer(
                        storage, client, (key, f"{b}/r1.csv.gz", len(payload), signature, 1)
                    )
                    == "VERIFIED"
                )
                assert client.listdir(a) == client.listdir(b) == ["r1.csv.gz"]
                for filename in (f"{a}/r1.csv.gz", f"{b}/r1.csv.gz"):
                    with client.open(filename, "rb") as current:
                        assert hashlib.sha256(current.read()).digest() == signature


def test_retry_retransmission_and_ack_keep_two_series_in_order(storage, monkeypatch, tmp_path):
    start, end = date(2026, 1, 1), date(2026, 1, 2)
    first, second = uuid4(), uuid4()
    storage.create_bucket(Bucket="artifacts")
    monkeypatch.setattr(storage, "close", lambda: None)
    evidence = tmp_path / "conflict.json"
    evidence.write_text('{"result":"HASH_MISMATCH"}')
    with (
        laboratory() as lab,
        lab.connection("warehouse") as warehouse,
        lab.connection("platform_control") as control,
        lab.connection("platform_control", admin=True) as admin,
    ):
        migrate(warehouse)
        migrate(control)
        warehouse.execute(
            "INSERT INTO ops.delivery_target VALUES ('z_receiver','baseline','settlements','1',true)"
        )
        monkeypatch.setattr(delivery, "control", lambda: lab.connection("platform_control"))
        monkeypatch.setattr(delivery, "reader", lambda: lab.connection("warehouse"))
        monkeypatch.setattr(delivery, "storage", lambda: storage)
        with TemporaryDirectory(prefix="delivery-exporter-", dir=ROOT / ".secrets") as d:
            private = Path(d)
            with server(private, exporter=True) as host:
                publish(warehouse, first, start, end, 100)
                bind_candidate(control, first)

                @contextmanager
                def lost_ack():
                    with connected(private, "exporter", host) as client:
                        rename = client.rename

                        def rename_then_stop(source, destination):
                            rename(source, destination)
                            raise InterruptedError("Pérdida del acuse tras publicar")

                        client.rename = rename_then_stop
                        yield client

                with monkeypatch.context() as fault:
                    fault.setattr(delivery, "outbound", lost_ack)
                    with pytest.raises(InterruptedError, match="Pérdida"):
                        delivery.deliver()
                lookup = """SELECT remote_path,checksum,state,fencing_token
                            FROM control.delivery_registry WHERE publication_id=%s AND target_id=%s"""
                original_path, signature, state, fence = control.execute(
                    lookup, (first, "sftp_out")
                ).fetchone()
                assert (state, fence) == ("PREPARED", 0)
                publish(warehouse, second, start, end, 110)
                bind_candidate(control, second)
                monkeypatch.setattr(
                    delivery, "outbound", lambda: connected(private, "exporter", host)
                )
                corrupt = b"incompatible"
                with connected(private, "exporter", host) as client:
                    with client.open(original_path, "rb") as original:
                        assert hashlib.sha256(original.read()).digest() == signature
                    with client.open(original_path, "wb") as remote:
                        remote.write(corrupt)
                with pytest.raises(delivery.Conflict, match="1 revisiones"):
                    delivery.deliver()
                assert control.execute(lookup, (first, "sftp_out")).fetchone()[2] == "CONFLICT"
                assert control.execute(lookup, (second, "sftp_out")).fetchone() is None

                def assert_revision_files(receiver):
                    with connected(private, "exporter", host) as client:
                        for publication, expected in ((first, "100.00"), (second, "110.00")):
                            remote, checksum, state, _ = control.execute(
                                lookup, (publication, receiver)
                            ).fetchone()
                            assert state == "DELIVERED"
                            with client.open(remote, "rb") as file:
                                content = file.read()
                            assert hashlib.sha256(content).digest() == checksum
                            values = list(
                                csv.DictReader(io.StringIO(gzip.decompress(content).decode()))
                            )
                            assert len(values) == 1
                            assert values[0]["net_current"] == expected
                            assert values[0]["beneficiary_account_masked"] == "SYN-ACCT-********"

                assert_revision_files("z_receiver")
                with delivery_operator(admin) as operator:
                    assert (
                        authorize(
                            operator,
                            first,
                            "sftp_out",
                            0,
                            "Conflicto confirmado en servidor de prueba",
                            evidence,
                        )
                        == 1
                    )
                stale = control.execute(
                    """UPDATE control.delivery_registry SET state='DELIVERED',acknowledged_at=clock_timestamp()
                       WHERE publication_id=%s AND target_id='sftp_out' AND fencing_token=0 AND state='PREPARED'""",
                    (first,),
                )
                assert stale.rowcount == 0
                assert delivery.deliver() == 2
                assert delivery.deliver() == 0
                assert_revision_files("sftp_out")
                revised_path, revised_sha, _, generation = control.execute(
                    lookup, (first, "sftp_out")
                ).fetchone()
                assert (
                    revised_path != original_path and revised_sha == signature and generation == 1
                )
                with connected(private, "exporter", host) as client:
                    with client.open(original_path, "rb") as file:
                        assert file.read() == corrupt
                    assert all(not item.endswith(".part") for item in client.listdir("/outbound"))
