"""G0 en PostgreSQL real y sondas de montaje. Todos los recursos son de este ensayo."""

import hashlib
import os
import re
import secrets
import shutil
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from functools import partial
from io import BytesIO
from uuid import uuid4

import psycopg
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from pe.axiz.data_engineering.security.crypto import (
    FieldContext,
    RawContext,
    decrypt_sensitive_field,
    encrypt_raw_stream,
    encrypt_sensitive_field,
    open_verified_raw,
)
from pe.axiz.data_engineering.security.crypto.keysets import KeyProvider, KeyUnavailable
from pe.axiz.simulators.api.secure_preview.identity import Accounts, create_verifiers
from pe.axiz.simulators.api.secure_preview.repository import Preview, PreviewError, Principal
from pe.axiz.simulators.api.secure_preview.router import BASE, ORIGIN, create_router

from infrastructure.init.crypto import directories, provision
from infrastructure.init.migrate import ROOT as MIGRATIONS
from infrastructure.init.migrate import MigrationError, migrate
from scripts.evidence import record
from scripts.g0_custody import WHEEL, laboratory


def test_migrations(tmp_path):
    with laboratory() as lab, lab.connection("platform_control") as conn:
        folder = tmp_path / "platform_control"
        folder.mkdir()
        first, second, *others = sorted((MIGRATIONS / "platform_control").glob("*.sql"))
        copy = folder / first.name
        shutil.copyfile(first, copy)
        assert migrate(conn, root=tmp_path) == [first.name]
        execution = uuid4()
        conn.execute(
            """
            INSERT INTO control.pipeline_execution
                (execution_id, dag_id, run_id, code_version, status, started_at)
            VALUES (%s, 'g0', 'upgrade', '1', 'SUCCESS', now())
        """,
            (execution,),
        )
        copy.write_bytes(first.read_bytes() + b"\n")
        with pytest.raises(MigrationError):
            migrate(conn, root=tmp_path)
        shutil.copyfile(first, copy)
        damaged = folder / second.name
        damaged.write_bytes(second.read_bytes() + b"\nSELECT 1 / 0;")
        with pytest.raises(psycopg.errors.DivisionByZero):
            migrate(conn, root=tmp_path)
        assert conn.execute("SELECT to_regclass('control.crypto_project')").fetchone() == (None,)
        assert conn.execute("SELECT count(*) FROM platform_init.schema_version").fetchone() == (1,)

        def upgrade(_):
            with lab.connection("platform_control") as other:
                return migrate(other)

        with ThreadPoolExecutor(max_workers=2) as pool:
            assert sorted(pool.map(upgrade, range(2))) == [
                [],
                [second.name, *(x.name for x in others)],
            ]
        assert conn.execute("SELECT execution_id FROM control.pipeline_execution").fetchone() == (
            execution,
        )
        with pytest.raises(MigrationError):
            damaged.unlink()
            migrate(conn, root=tmp_path)
        assert migrate(conn) == []


def check_reader(lab, registry, role):
    purposes = ["field", "raw"] if role == "airflow-worker" else ["field"]
    keys = [
        [alias, version, digest.hex()]
        for (alias, version), digest in registry.approved.items()
        if alias.removeprefix("settlements_") in purposes
    ]
    assert len(keys) == 2 * len(purposes)
    assert lab.probe(role, keys=keys) == purposes


def test_bootstrap_rotation_and_restore():
    with laboratory() as lab:
        storage = lab.private / "isolated-storage"
        storage.mkdir(mode=0o700)

        def empty():
            return not any(storage.iterdir())

        with (
            lab.connection("platform_control") as control,
            lab.connection("warehouse") as warehouse,
        ):
            migrate(control)
            migrate(warehouse)
            args = (control, warehouse, lab.project, lab.root)
            with pytest.raises(KeyUnavailable):
                provision(*args)
            marker = storage / "manifest"
            marker.touch()
            with pytest.raises(KeyUnavailable):
                provision(*args, new_storage_check=empty)
            marker.unlink()
            warehouse.execute(
                """
                INSERT INTO ops.publication_ledger(publication_id, release_id, checksum)
                VALUES (%s, 'previous', %s)
            """,
                (uuid4(), bytes(32)),
            )
            with pytest.raises(KeyUnavailable):
                provision(*args, new_storage_check=empty)
            warehouse.execute("DELETE FROM ops.publication_ledger WHERE release_id = 'previous'")
            assert not any(lab.root.glob("*/*"))
            first = provision(*args, new_storage_check=empty)
            assert first.active == "v0001"
            assert provision(*args, new_storage_check=empty) == first
            with pytest.raises(KeyUnavailable):
                provision(control, warehouse, uuid4(), lab.root)
            with pytest.raises(KeyUnavailable):
                provision(*args, rotate_to="v0003")
            control.execute("""
                INSERT INTO control.crypto_key_retention(alias, version, reference_type, reference_id)
                VALUES ('settlements_raw', 'v0001', 'BACKUP', 'g0')
            """)
            with pytest.raises(psycopg.errors.ForeignKeyViolation):
                control.execute(
                    "DELETE FROM control.crypto_key_registry WHERE alias='settlements_raw'"
                )

        provider = KeyProvider(directories(lab.root), first.approved)
        common = dict(profile_version="1", contract_version="2", keyset_version=first.active)
        field = FieldContext(record_id="s1", record_version="1", **common)
        raw = RawContext(capture_id="c1", source_id="sftp_settlements", **common)
        value = "SYN-ACCT-" + os.urandom(4).hex()
        sealed = encrypt_sensitive_field(value, field, provider.field(field))
        payload = os.urandom(2**20 + 1)
        encrypted = storage / "capture.tink"
        with encrypted.open("xb") as target:
            original = encrypt_raw_stream(
                BytesIO(payload),
                target,
                raw,
                provider.raw(raw),
                expected_size=len(payload),
                max_bytes=len(payload),
            )
        assert lab.probe("platform-init") == "v0001"
        assert lab.probe("platform-init", rotate_to="v0002") == "v0002"
        assert lab.probe("platform-init", rotate_to="v0002") == "v0002"
        with (
            lab.connection("platform_control") as control,
            lab.connection("warehouse") as warehouse,
        ):
            rotated = provision(control, warehouse, lab.project, lab.root)
            assert len(rotated.approved) == 4
            assert first.approved.items() <= rotated.approved.items()
        check_reader(lab, rotated, "airflow-worker")
        check_reader(lab, rotated, "source-api")

        backup = lab.private / "backup"
        shutil.copytree(lab.root, backup)
        lab.compose("restart", "postgres-platform")
        lab.start()
        assert lab.probe("platform-init") == "v0002"
        key = lab.root / "raw/settlements_raw.v0001.tink.json"
        key.unlink()
        with pytest.raises(KeyUnavailable):
            lab.probe("platform-init")
        assert not key.exists()
        with pytest.raises(KeyUnavailable):
            KeyProvider(directories(lab.root), rotated.approved).raw(raw)
        shutil.copy2(key.with_name("settlements_raw.v0002.tink.json"), key)
        with pytest.raises(KeyUnavailable):
            lab.probe("platform-init", rotate_to="v0003")
        assert not list(lab.root.glob("*/*.v0003.*"))
        shutil.copy2(backup / "raw" / key.name, key)
        assert lab.probe("platform-init") == "v0002"
        with (
            lab.connection("platform_control") as control,
            lab.connection("warehouse") as warehouse,
        ):
            restored = provision(control, warehouse, lab.project, lab.root)
        assert restored == rotated
        historical = KeyProvider(directories(lab.root), restored.approved)
        assert decrypt_sensitive_field(sealed, field, historical.field(field)) == value
        digest = hashlib.sha256()
        with encrypted.open("rb") as source:
            open_verified_raw(
                source, raw, historical.raw(raw), original=original, stage_private=digest.update
            )
        assert digest.digest() == hashlib.sha256(payload).digest()
        images = sorted(set(lab.compose("config", "--images").splitlines()))
    record(
        "custody",
        {
            "scope": "isolated_postgres_host_and_container_key_mounts",
            "status": "PASS",
            "versions": [first.active, restored.active],
            "images": images,
            "effective_uid": os.geteuid(),
            "sdk_sha256": hashlib.sha256(WHEEL.read_bytes()).hexdigest(),
            "initialized_keysets": len(restored.approved),
            "historical_read_after_restore": True,
            "missing_and_replaced_rejected": True,
            "read_only_mounts": {"airflow-worker": ["field", "raw"], "source-api": ["field"]},
        },
    )


def test_preview_sql():
    with (
        laboratory() as lab,
        lab.connection("platform_control") as control,
        lab.connection("warehouse") as warehouse,
    ):
        migrate(control)
        migrate(warehouse)
        store = lab.private / "storage"
        store.mkdir(mode=0o700)
        registry = provision(
            control,
            warehouse,
            lab.project,
            lab.root,
            new_storage_check=lambda: not any(store.iterdir()),
        )
        field_provider = KeyProvider(
            {"field": lab.root / "field"},
            {k: v for k, v in registry.approved.items() if k[0] == "settlements_field"},
        )
        reader = partial(lab.connection, "warehouse", preview="preview_reader")
        writer = partial(lab.connection, "platform_control", preview="preview_audit_writer")
        preview = Preview(reader, writer, field_provider)
        principal = Principal("operator", "preview_reveal", frozenset({"RECONCILE"}))

        def denied(
            code, *, identity=principal, settlement="s1", release="semantic-1", purpose="RECONCILE"
        ):
            with pytest.raises(PreviewError) as error:
                preview.reveal(identity, settlement, release, purpose)
            assert error.value.status == code

        with reader() as ro, writer() as audit:
            assert ro.execute("SHOW transaction_read_only").fetchone() == ("on",)
            for relation in ("gold_store.fct_settlements", "ops.active_semantic_release"):
                with pytest.raises(psycopg.errors.InsufficientPrivilege):
                    ro.execute("SELECT * FROM " + relation)
            for query in (
                "SELECT * FROM control.secure_preview_audit",
                "UPDATE control.secure_preview_audit SET decision='DENY'",
                "DELETE FROM control.secure_preview_audit",
                "SELECT * FROM control.crypto_key_registry",
            ):
                with pytest.raises(psycopg.errors.InsufficientPrivilege):
                    audit.execute(query)
        for db, role in (
            ("warehouse", "preview_audit_writer"),
            ("platform_control", "preview_reader"),
        ):
            with pytest.raises(psycopg.OperationalError):
                lab.connection(db, preview=role).close()
        assert warehouse.execute("""
            SELECT relkind FROM pg_class WHERE oid = 'secure_preview.settlements_current'::regclass
        """).fetchone() == ("v",)
        assert not preview.masked()
        denied(503)

        publication = uuid4()
        context = FieldContext(
            record_id="s1",
            record_version="1",
            profile_version="1",
            contract_version="2",
            keyset_version="v0001",
        )
        value = "SYN-ACCT-" + os.urandom(4).hex()
        sealed = encrypt_sensitive_field(value, context, field_provider.field(context))
        with warehouse.transaction():
            warehouse.execute("""
                INSERT INTO ops.gold_release(release_id,publication_id,snapshots,counts,status,checksum)
                VALUES ('00000000-0000-4000-8000-000000000001',gen_random_uuid(),'{}','{}','STAGED',decode(repeat('ab',32),'hex'));
                CREATE TABLE gold_store.fct_settlements_r001 PARTITION OF gold_store.fct_settlements
                FOR VALUES IN ('00000000-0000-4000-8000-000000000001')
            """)
            warehouse.execute(
                """
                INSERT INTO gold_store.fct_settlements VALUES
                    ('00000000-0000-4000-8000-000000000001','s1','t1','2026-01-01','PEN',100,3,97,%s,'SYN-ACCT-********',
                     '1','1','2','settlements_field','v0001','m1',0,0,0,97,97),
                    ('00000000-0000-4000-8000-000000000001','s2','t2','2026-01-01','PEN',100,3,97,%s,'SYN-ACCT-********',
                     '1','1','2','settlements_field','v0001','m1',0,0,0,97,97)
            """,
                (sealed, sealed),
            )
            warehouse.execute(
                """
                INSERT INTO ops.publication_ledger(publication_id, release_id, checksum)
                VALUES (%s, '00000000-0000-4000-8000-000000000001', %s)
            """,
                (publication, hashlib.sha256(sealed).digest()),
            )
            warehouse.execute(
                """
                INSERT INTO ops.semantic_release_ledger
                    (semantic_release_id, gold_release_id, publication_id, model_version,
                        ddl_sha256, contract_sha256, manifest_uri, manifest_sha256, status)
                VALUES ('semantic-1', '00000000-0000-4000-8000-000000000001', %s, 'g0', %s,%s,'fixture://g0',%s,'CANDIDATE')
            """,
                (
                    publication,
                    *[hashlib.sha256(k).digest() for k in (b"ddl", b"contract", b"manifest")],
                ),
            )
            warehouse.execute(
                "INSERT INTO ops.active_semantic_release VALUES ('payments','semantic-1')"
            )
        assert not preview.masked()
        warehouse.execute("UPDATE ops.semantic_release_ledger SET status='CERTIFIED'")
        page = preview.masked(limit=1)
        assert page[0]["net_amount"] == Decimal("97.00")
        assert page[0]["beneficiary_account_masked"] == "SYN-ACCT-********"
        assert not any("crypto" in k or "ciphertext" in k for k in page[0])
        denied(403, identity=Principal("masked", "preview_masked", principal.purposes))
        denied(403, purpose="FORBIDDEN")
        denied(404, settlement="absent")
        denied(409, release="previous")
        denied(503, settlement="s2")
        with preview.snapshot() as conn:
            assert conn.execute("SHOW transaction_isolation").fetchone() == ("repeatable read",)
            with pytest.raises(psycopg.errors.LockNotAvailable), warehouse.transaction():
                warehouse.execute("SET LOCAL lock_timeout='150ms'")
                warehouse.execute("DELETE FROM ops.active_semantic_release")
        with warehouse.transaction():
            warehouse.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended('edep.semantic.release',0))"
            )
            denied(503)
        result = preview.reveal(principal, "s1", "semantic-1", "RECONCILE")
        assert (
            hashlib.sha256(result.value.encode()).digest()
            == hashlib.sha256(value.encode()).digest()
        )
        assert control.execute(
            """
            SELECT decision, code FROM control.secure_preview_audit WHERE request_id = %s
        """,
            (result.request_id,),
        ).fetchone() == ("ALLOW", "PREPARED")
        assert control.execute("""
            SELECT count(*) FROM control.secure_preview_audit WHERE decision='DENY'
        """).fetchone() == (7,)
        exercise_http(lab, preview, control, warehouse, hashlib.sha256(value.encode()).digest())
        assert control.execute("""
            SELECT decision, count(*) FROM control.secure_preview_audit GROUP BY decision ORDER BY decision
        """).fetchall() == [("ALLOW", 2), ("DENY", 14)]
        with pytest.raises(PreviewError, match="AUDIT_UNAVAILABLE"):
            preview.reveal(principal, "s1", "semantic-1", "RECONCILE")
    record(
        "preview-sql",
        {
            "scope": "isolated_sql_synthetic_release",
            "status": "PASS",
            "ordinary_view": True,
            "audited_denials": 14,
            "audited_allow": 2,
            "http": "FastAPI TestClient",
            "audit_failure_blocked": True,
            "release_lock": True,
        },
    )


def exercise_http(lab, preview, control, warehouse, oracle):
    path = lab.private / "accounts"
    full = ("operator", secrets.token_urlsafe(32))
    masked = ("masked", secrets.token_urlsafe(32))
    create_verifiers(
        path,
        {
            full[0]: ("preview_reveal", full[1]),
            masked[0]: ("preview_masked", masked[1]),
        },
    )
    app = FastAPI()
    app.include_router(create_router(preview, Accounts(path)))
    resource = BASE + "/reveal"
    data = {"settlement_id": "s1", "release_id": "semantic-1", "purpose_code": "RECONCILE"}
    with TestClient(app, base_url=ORIGIN) as client:
        for url in (BASE, BASE + "/status", BASE + "/assets/preview.js"):
            blocked = client.get(url, headers={"Authorization": "Bearer unrelated"})
            assert blocked.status_code == 401
            assert blocked.headers["cache-control"] == "no-store"
        assert client.get(BASE, auth=("operator", "wrong")).status_code == 401
        assert client.get(resource, auth=full).status_code == 405
        assert client.get(BASE + "/status", auth=masked).json()["status"] == "READY"
        assert client.get(BASE + "?limit=101", auth=full).status_code == 400
        restricted = client.get(BASE, auth=masked)
        assert "Revelar referencia" not in restricted.text
        page = client.get(BASE + "?limit=1", auth=full)
        assert page.status_code == 200
        assert "frame-ancestors 'none'" in page.headers["content-security-policy"]
        assert "SYN-ACCT-********" in page.text and "Revelar referencia" in page.text
        assert "crypto_" not in page.text and "ciphertext" not in page.text
        cursor = re.search(r"cursor=([a-zA-Z0-9_-]+)", page.text)[1]
        assert "s2" in client.get(BASE + "?cursor=" + cursor, auth=full).text
        assert client.get(BASE + "?cursor=" + cursor, auth=masked).status_code == 400

        def headers(page):
            return {
                "Origin": ORIGIN,
                "X-CSRF-Token": re.search('data-token="([^"]+)"', page.text)[1],
            }

        def attempt(code, auth=full, custom=None, **changes):
            response = client.post(
                resource, json={**data, **changes}, headers=custom or headers(page), auth=auth
            )
            assert response.status_code == code
            assert response.headers["cache-control"] == "no-store"
            if code != 200:
                assert set(response.json()) == {"code"}
            return response

        attempt(403, masked, headers(restricted))
        attempt(403, custom=headers(restricted))
        attempt(403, custom={"Origin": ORIGIN})
        attempt(403, custom={**headers(page), "Origin": "http://example.invalid"})
        attempt(409, release_id="expired")
        attempt(404, settlement_id="missing")
        warehouse.execute("UPDATE ops.semantic_release_ledger SET status='REJECTED'")
        assert client.get(BASE + "/status", auth=full).json()["status"] == "WAITING_RELEASE"
        attempt(503)
        warehouse.execute("UPDATE ops.semantic_release_ledger SET status='CERTIFIED'")
        response = attempt(200).json()
        assert set(response) == {"value", "request_id", "release_id"}
        assert hashlib.sha256(response["value"].encode()).digest() == oracle
        control.execute("REVOKE ALL ON control.secure_preview_audit FROM preview_audit_writer")
        assert attempt(503).json()["code"] == "AUDIT_UNAVAILABLE"
