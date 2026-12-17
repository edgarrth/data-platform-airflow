"""P19 contra RustFS desechable y PostgreSQL sin red."""

import hashlib
import secrets
import subprocess
import time
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import boto3
import psycopg
import pytest
import yaml
from botocore.exceptions import ClientError
from pe.axiz.pipelines.jobs.python.operations import staging
from pe.axiz.pipelines.jobs.python.operations.maintenance import maintain
from pe.axiz.pipelines.jobs.python.processing.plans import digest
from psycopg.types.json import Jsonb

from tests.integration.streaming import recovery

ROOT = recovery.ROOT
postgres = recovery.postgres


@pytest.fixture
def storage(tmp_path):
    spec = yaml.safe_load((ROOT / "infrastructure/compose/storage.yaml").read_text())["services"][
        "rustfs"
    ]
    login = secrets.token_hex(10)
    password = secrets.token_hex(20)
    cmd = [
        "docker",
        "run",
        "--rm",
        "-d",
        "--memory",
        "384m",
        "--tmpfs",
        "/data:mode=1777",
        "-p",
        "127.0.0.1::9000",
    ]
    for name, value in (("rustfs_access", login), ("rustfs_secret", password)):
        path = tmp_path / name
        path.write_text(value)
        path.chmod(0o444)
        cmd.extend(["-v", str(path) + ":/run/secrets/" + name + ":ro"])
    for key, value in spec["environment"].items():
        cmd.extend(["-e", key + "=" + value])
    instance = subprocess.check_output([*cmd, spec["image"]], text=True, timeout=60).strip()
    try:
        address = subprocess.check_output(
            ["docker", "port", instance, "9000/tcp"], text=True
        ).strip()
        assert address.startswith("127.0.0.1:")
        client = boto3.client(
            "s3",
            endpoint_url="http://" + address,
            region_name="us-east-1",
            aws_access_key_id=login,
            aws_secret_access_key=password,
        )
        for _ in range(90):
            if not subprocess.run(
                ["docker", "exec", instance, "curl", "-fsS", "http://127.0.0.1:9000/health"],
                capture_output=True,
                timeout=5,
            ).returncode:
                try:
                    client.create_bucket(Bucket=staging.BUCKET)
                except ClientError as exc:
                    if exc.response["ResponseMetadata"]["HTTPStatusCode"] != 503:
                        raise
                else:
                    break
            time.sleep(1)
        else:
            raise TimeoutError("RustFS no aceptó la creación del bucket del laboratorio")
        yield client
    finally:
        subprocess.run(["docker", "stop", "--timeout", "10", instance], check=True, timeout=60)


def test_staging(postgres, storage, monkeypatch):
    db = postgres
    ddl = ROOT / "infrastructure/init/migrations/platform_control"
    run = uuid4()
    root = staging.prefix(run)
    target = root + "0/attempt_123/part-001.snappy.parquet"
    second = root + "0/attempt_123/part-002.snappy.parquet"
    published = root.removesuffix("_temporary/") + "part-002.parquet"
    protected = root.removesuffix("_temporary/") + "part-003.parquet"
    for key in [target, second, published, protected, root + "unrelated.checkpoint"]:
        storage.put_object(Bucket=staging.BUCKET, Key=key, Body=b"fixture")
    assert not staging.candidates(storage, run, datetime.now(UTC) - timedelta(days=90), set())
    # El reloj simulado se limita al tiempo de creación de fixtures del bucket aislado.
    scan = staging.candidates
    monkeypatch.setattr(
        staging, "candidates", lambda s, r, cut, keys: scan(s, r, cut + timedelta(days=91), keys)
    )
    with pytest.raises(ClientError) as exc:
        storage.delete_object(
            Bucket=staging.BUCKET,
            Key=target,
            IfMatch='"' + hashlib.md5(b"other", usedforsecurity=False).hexdigest() + '"',
        )
    assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 412

    db.execute((ddl / "V0022__laboratory.sql").read_text())
    db.execute((ddl / "V0036__staging_retention.sql").read_text())
    db.execute(
        "GRANT SELECT ON control.lab_experiment TO ingest;GRANT SELECT,INSERT ON control.operation_report TO ingest"
    )
    monkeypatch.setattr(staging, "client", lambda: storage)
    monkeypatch.setattr(storage, "close", lambda: None)
    conf = dict(scope=staging.SCOPE, experiment=str(run))
    with pytest.raises(ValueError, match="activo"):
        maintain(db, "active", conf)
    with psycopg.connect(db.info.dsn, autocommit=True) as lock:
        lock.execute("SELECT pg_advisory_lock(hashtextextended(%s,0))", (str(run),))
        with pytest.raises(ValueError, match="ocupado"):
            maintain(db, "locked", conf)
    for invalid in (target, "runs/legacy/parquet/part-001.parquet"):
        legacy = {"parquet": [{"key": invalid}]}
        db.execute(
            """INSERT INTO control.lab_experiment VALUES (%s,'P22','{}',%s,%s,now()-interval '100 days')""",
            (run, Jsonb(legacy), digest([{}, legacy])),
        )
        with pytest.raises(ValueError, match="heredado"):
            maintain(db, "legacy", conf)
        db.execute("DELETE FROM control.lab_experiment WHERE experiment=%s", (run,))
    result = {"parquet": [{"key": k} for k in (published, protected)]}
    db.execute(
        """INSERT INTO control.lab_experiment VALUES (%s,'P22','{}',%s,%s,now()-interval '100 days')""",
        (run, Jsonb(result), digest([{}, result])),
    )
    db.execute("SET SESSION AUTHORIZATION ingest")
    dry = maintain(db, "dry", conf)
    assert dry["deleted"] == 0 and [r["key"] for r in dry["inventory"]] == [target, second]
    approval = uuid4()
    action = dict(**conf, dry_run=False, approval_id=str(approval))
    with pytest.raises(ValueError, match="autorización"):
        maintain(db, "delete", action)
    for reason in ("actor", "hash", "expired"):
        maintain(db, reason, conf)
        db.execute("RESET SESSION AUTHORIZATION")
        bad = uuid4()
        with pytest.raises(psycopg.errors.RaiseException):
            db.execute(
                """INSERT INTO control.staging_retention_approval
             (approval_id,experiment,dry_run_id,inventory_sha256,actor,valid_until)
             VALUES(%s,%s,%s,%s,'other',now()+interval '5 minutes')""",
                (bad, run, reason, dry["inventory_sha256"]),
            )
        db.execute(
            """INSERT INTO control.staging_retention_approval
            (approval_id,experiment,dry_run_id,inventory_sha256,valid_until)
            VALUES(%s,%s,%s,%s,now()+%s)""",
            (
                bad,
                run,
                reason,
                "0" * 64 if reason == "hash" else dry["inventory_sha256"],
                timedelta(seconds=0.5 if reason == "expired" else 60),
            ),
        )
        if reason == "expired":
            db.execute("SELECT pg_sleep(0.6)")
        if reason != "actor":
            db.execute("SET SESSION AUTHORIZATION ingest")
        with pytest.raises(ValueError, match="autorización"):
            maintain(db, "invalid", action | {"approval_id": str(bad)})
        db.execute("SET SESSION AUTHORIZATION ingest")
    db.execute("RESET SESSION AUTHORIZATION")
    assert (
        "inventory"
        not in db.execute(
            "SELECT results FROM ops_reporting.operations WHERE run_id='dry'"
        ).fetchone()[0]
    )
    db.execute(
        """INSERT INTO control.staging_retention_approval
        (approval_id,experiment,dry_run_id,inventory_sha256,valid_until) VALUES(%s,%s,'dry',%s,now()+interval '3 seconds')""",
        (approval, run, dry["inventory_sha256"]),
    )
    db.execute("SET SESSION AUTHORIZATION ingest")
    with pytest.raises(ValueError, match="sustituido"):
        staging.remove(storage, run, dry["inventory"], [])
    with pytest.raises(ValueError, match="fuera"):
        staging.remove(storage, run, [{"key": published}], [])
    from unittest.mock import Mock

    page = Mock()
    entry = storage.list_objects_v2(Bucket=staging.BUCKET, Prefix=target)["Contents"][0]
    page.get_paginator.return_value.paginate.return_value = [{"Contents": [entry] * 101}]
    with pytest.raises(ValueError, match="límite"):
        scan(page, run, datetime.now(UTC) + timedelta(days=1), set())
    delete = storage.delete_object

    def interrupt(**params):
        if params["Key"] == second:
            raise RuntimeError("borrado parcial")
        return delete(**params)

    with monkeypatch.context() as fault:
        fault.setattr(storage, "delete_object", interrupt)
        with pytest.raises(RuntimeError, match="parcial"):
            maintain(db, "delete", action)
    staging.require_absent(storage, [target])
    assert storage.head_object(Bucket=staging.BUCKET, Key=second)["ContentLength"] == 7
    with monkeypatch.context() as fault:
        fault.setattr(staging, "record", Mock(side_effect=RuntimeError("interrupción")))
        with pytest.raises(RuntimeError, match="interrupción"):
            maintain(db, "delete", action)
    assert (
        db.execute(
            "SELECT inventory FROM control.staging_retention_claim WHERE run_id='delete'"
        ).fetchone()[0]
        == dry["inventory"]
    )
    db.execute("RESET SESSION AUTHORIZATION")
    db.execute("DELETE FROM control.operation_report WHERE run_id='dry'")
    db.execute("SET SESSION AUTHORIZATION ingest")
    db.execute("SELECT pg_sleep(3.1)")
    with pytest.raises(ValueError, match="utilizada"):
        maintain(db, "second", action)
    saved = maintain(db, "delete", action)
    assert (
        saved["deleted"] == 0
        and saved["already_absent"] == 2
        and saved["recovered"]
        and saved["claimed_at"]
        and maintain(db, "delete", action) == saved
    )
    keys = {item["Key"] for item in storage.list_objects_v2(Bucket=staging.BUCKET)["Contents"]}
    assert (
        target not in keys
        and second not in keys
        and {protected, published, root + "unrelated.checkpoint"} <= keys
    )
    db.execute("RESET SESSION AUTHORIZATION")
