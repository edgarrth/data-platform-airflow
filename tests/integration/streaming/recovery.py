"""F01 con PostgreSQL 16 efímero y respuestas de Flink controladas por la prueba."""

import re
import subprocess
import time
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import psycopg
import pytest
from pe.axiz.pipelines.jobs.python.streaming import release

ROOT = Path(__file__).resolve().parents[3]
DDL = ROOT / "infrastructure/init/migrations/platform_control/V0015__flink_release.sql"
KEY = "payment_correlation_live"
STOP = "STOP_WITH_SAVEPOINT"


@pytest.fixture(scope="module")
def postgres():
    image = re.search(
        r"image: (postgres:16-alpine@sha256:[0-9a-f]{64})",
        (ROOT / "infrastructure/compose.yaml").read_text(),
    )[1]
    with TemporaryDirectory() as folder:
        shared = Path(folder) / "socket"
        shared.mkdir()
        shared.chmod(0o777)  # El directorio padre es privado, el proceso del contenedor usa UID 70.
        command = [
            "docker",
            "run",
            "--rm",
            "-i",
            "--user",
            "postgres",
            "--network",
            "none",
            "--memory",
            "256m",
            "--tmpfs",
            "/var/lib/postgresql/data:rw,size=100m,uid=70,gid=70",
            "-v",
            f"{shared}:/socket",
            "--entrypoint",
            "sh",
            image,
            "-ec",
            """initdb --auth-local=trust --auth-host=reject -D "$PGDATA" >/dev/null
            pg_ctl -D "$PGDATA" -o '-k /socket -c listen_addresses= -c shared_buffers=16MB' -l /tmp/postgres.log -w start
            cat >/dev/null
            pg_ctl -D "$PGDATA" -m fast -w stop""",
        ]
        with subprocess.Popen(command, stdin=subprocess.PIPE) as server:
            for _ in range(200):
                if (shared / ".s.PGSQL.5432").exists() or server.poll() is not None:
                    break
                time.sleep(0.1)
            with psycopg.connect(
                host=str(shared), user="postgres", dbname="postgres", autocommit=True
            ) as db:
                db.execute("""CREATE SCHEMA control; CREATE SCHEMA ops_reporting; CREATE ROLE ingest;
                CREATE TABLE control.transport_outbox(created_at timestamptz, dispatched_at timestamptz, quarantined_at timestamptz);
                CREATE TABLE control.cdc_validation(id bigint)""")
                db.execute(DDL.read_text())
                db.execute("""GRANT USAGE ON SCHEMA control TO ingest;
                GRANT SELECT,UPDATE ON control.flink_job TO ingest;
                GRANT SELECT,INSERT,UPDATE ON control.flink_operation TO ingest;
                GRANT SELECT ON control.flink_approval TO ingest""")
                yield db


@pytest.fixture
def db(postgres):
    with postgres.transaction(force_rollback=True):
        postgres.execute("SET LOCAL ROLE ingest")
        yield postgres


def order(action, generation, approval=None):
    return release.validate(
        dict(job_key=KEY, action=action, expected_generation=generation, approval_id=approval)
    )


def approve(db, action, generation):
    value = str(uuid4())
    db.execute("RESET ROLE")
    db.execute(
        """INSERT INTO control.flink_approval VALUES(%s,%s,%s,%s,'PENDING_MODEL','fixture',now()+interval '1 minute')""",
        (value, KEY, action, generation),
    )
    db.execute("SET LOCAL ROLE ingest")
    return order(action, generation, value)


@pytest.mark.parametrize("action", [STOP, "RESTART", "ROLLBACK", "START"])
def test_requires_approval(action):
    with pytest.raises(ValueError):
        order(action, 1)


def test_lease_fencing(db):
    start = order("START", 0)
    op = release.acquire(db, start, "first")
    with pytest.raises(ValueError, match="lease"):
        release.acquire(db, start, "other")
    db.execute(
        "UPDATE control.flink_job SET lease_until=now()-interval '1 second' WHERE job_key=%s",
        (KEY,),
    )
    with pytest.raises(RuntimeError, match="lease"):
        release.guard(db, op)
    assert release.acquire(db, start, "first")["generation"] == 1


def test_foreign_approval(db):
    db.execute(
        "UPDATE control.flink_job SET state='RUNNING', generation=1 WHERE job_key=%s", (KEY,)
    )
    permit = approve(db, STOP, 1)
    with pytest.raises(PermissionError):
        release.acquire(db, {**permit, "action": "RESTART"}, "mismatch")


def test_restart_from_savepoint(db, monkeypatch):
    live = []
    submissions = []
    saved = []

    def submit(op, restore):
        job_id = uuid4().hex
        live.append(dict(name=f"{KEY}-g{op['generation']}", state="RUNNING", jid=job_id))
        submissions.append(restore)
        return job_id

    def api(path, body=None):
        if path == "/overview":
            return {"slots-available": 1}
        if path == "/jobs/overview":
            return dict(jobs=live)
        if path.endswith("/checkpoints"):
            location = (
                f"s3://artifacts/checkpoints/flink/{KEY}/{len(submissions)}/{live[0]['jid']}/chk-1"
            )
            return dict(
                latest=dict(
                    completed=dict(
                        id=1, external_path=location, trigger_timestamp=int(time.time() * 1000)
                    )
                )
            )
        if path.endswith("/stop"):
            assert path == f"/jobs/{live.pop()['jid']}/stop"
            assert not body["drain"]
            saved.append(body["targetDirectory"] + "savepoint-abc123-f01234")
            return {"request-id": body["triggerId"]}
        assert "/savepoints/" in path
        return dict(status=dict(id="COMPLETED"), operation=dict(location=saved[-1]))

    monkeypatch.setattr(release, "api", api)
    monkeypatch.setattr(release, "submit", submit)

    def run(req):
        op = release.acquire(db, req, str(uuid4()))
        ack = release.apply(db, op)
        assert release.apply(db, op) == ack
        verified = release.verify(ack)
        result = release.persist(db, verified)
        assert release.persist(db, verified) == result
        return result

    first = run(order("START", 0))
    assert first["generation"] == 1
    stopped = run(approve(db, STOP, 1))
    assert stopped["state"] == "STOPPED" and not live
    restored = run(approve(db, "START", 1))
    assert restored["generation"] == 2 and restored["job_id"] != first["job_id"]
    assert submissions == [None, saved[0]]
    assert len(live) == 1
    with pytest.raises(ValueError, match="obsoleta"):
        release.acquire(db, approve(db, STOP, 1), "stale")


def test_reused_order(db):
    start = order("START", 0)
    release.acquire(db, start, "same")
    with pytest.raises(ValueError, match="otra orden"):
        release.acquire(db, {**start, "job_key": "fraud_risk_live"}, "same")


def test_monotone_checkpoint(db):
    from pe.axiz.pipelines.jobs.python.streaming.health import reconcile

    job_id = "f" * 32
    db.execute(
        "UPDATE control.flink_job SET state='RUNNING', generation=2, job_id=%s WHERE job_key=%s",
        (job_id, KEY),
    )

    def update(n, key=job_id, generation=2):
        path = f"s3://artifacts/checkpoints/flink/{KEY}/{generation}/{key}/chk-{n}"
        reconcile(
            db,
            dict(
                jobs=[
                    dict(
                        job=KEY,
                        healthy=True,
                        generation=generation,
                        job_id=key,
                        checkpoint_path=path,
                        checkpoint_id=n,
                    )
                ]
            ),
        )
        return db.execute(
            "SELECT checkpoint_path FROM control.flink_job WHERE job_key=%s", (KEY,)
        ).fetchone()[0]

    latest = update(7)
    assert latest.endswith("/chk-7")
    assert update(6) == update(9, generation=1) == update(12, key="0" * 32) == latest
    release.acquire(db, approve(db, STOP, 2), "stop")
    assert update(13) == latest
