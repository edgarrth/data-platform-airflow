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
            touch /socket/ready
            cat >/dev/null
            pg_ctl -D "$PGDATA" -m fast -w stop""",
        ]
        with subprocess.Popen(command, stdin=subprocess.PIPE) as server:
            for _ in range(900):
                if (shared / "ready").exists() or server.poll() is not None:
                    break
                time.sleep(0.1)
            if not (shared / "ready").exists():
                raise RuntimeError("PostgreSQL aislado no terminó el arranque")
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
    with pytest.raises(ValueError, match="procedencia"):
        release.verified_savepoint(db, KEY, 1, "PENDING_MODEL", saved[0] + "x")
    with pytest.raises(ValueError, match="procedencia"):
        release.verified_savepoint(db, KEY, 1, str(uuid4()), saved[0])
    reverted = run(approve(db, "ROLLBACK", 2))
    assert reverted["generation"] == 3
    assert reverted["restore_path"] == saved[0] == submissions[-1]
    assert len(saved) == 2 and saved[0] != saved[1]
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


def test_prediction_index_is_cumulative(postgres):
    from datetime import UTC, datetime, timedelta
    from decimal import Decimal
    from itertools import permutations

    from pe.axiz.pipelines.jobs.python.streaming import predictions

    with postgres.transaction(force_rollback=True):
        postgres.execute("""CREATE SCHEMA ml_control;
        CREATE TABLE ml_control.candidate(candidate_id uuid PRIMARY KEY);
        CREATE TABLE ml_control.dataset(dataset_id uuid PRIMARY KEY);
        CREATE TABLE ml_control.prediction(prediction_id text,revision bigint,candidate_id uuid,decision text,score float,batch_id uuid);
        CREATE TABLE ml_control.batch_manifest(batch_id uuid,decision_at timestamptz);
        CREATE TABLE ml_control.batch_commit(batch_id uuid,snapshot_id bigint);
        CREATE TABLE control.risk_publication(window_id uuid,owner text,gold_snapshot_id bigint);
        CREATE TABLE control.stream_delivery(generation uuid,topic text,partition_id int,kafka_offset bigint,window_id uuid,
            PRIMARY KEY(generation,topic,partition_id,kafka_offset))""")
        postgres.execute((DDL.parent / "V0033__prediction_index.sql").read_text())
        postgres.execute((DDL.parent / "V0044__realtime_prediction_observations.sql").read_text())
        key = uuid4()
        postgres.execute("INSERT INTO ml_control.candidate VALUES (%s)", (key,))
        generation = uuid4()
        offset = 0
        stamp = datetime.now(UTC)

        def add(pid, number, decision="REVIEW", proof=b"a" * 32, partition=0):
            nonlocal offset
            offset += 1
            position = (generation, "risk.predictions.v1", partition, offset)
            postgres.execute(
                "INSERT INTO control.stream_delivery VALUES(%s,%s,%s,%s,%s)", (*position, uuid4())
            )
            return (
                *position,
                pid,
                1,
                key,
                stamp,
                decision,
                Decimal(number),
                proof,
                predictions.POLICY,
            )

        def outcome(pid):
            return postgres.execute(
                "SELECT status,score,deliveries FROM ml_control.model_prediction_index WHERE prediction_id=%s",
                (pid,),
            ).fetchone()

        for index, values in enumerate(permutations(["0.6", "0.6000000009", "0.6000000018"])):
            pid = f"{index:064x}"
            for value in values:
                row = add(pid, value)
                predictions.register(postgres, [row], [])
                predictions.register(postgres, [row], [])
            assert outcome(pid) == ("DISPUTED", None, 3)
        pid = "a" * 64
        low = add(pid, "0.6")
        high = add(pid, "0.600000001")
        predictions.register(postgres, [high, low, add(pid, "0.6000000001", partition=1)], [])
        assert outcome(pid) == ("REVIEW", Decimal("0.6"), 3)
        predictions.register(postgres, [add(pid, "0.6", proof=b"b" * 32)], [])
        assert outcome(pid) == ("DISPUTED", None, 4)
        for index, pair in enumerate(permutations([("0.4999999999", "PASS"), ("0.5", "REVIEW")])):
            pid = f"{index + 10:064x}"
            predictions.register(postgres, [add(pid, *item) for item in pair], [])
            assert outcome(pid) == ("DISPUTED", None, 2)

        dataset = uuid4()
        postgres.execute("INSERT INTO ml_control.dataset VALUES (%s)", (dataset,))
        postgres.execute("""
            GRANT USAGE ON SCHEMA ml_control TO ingest;
            GRANT SELECT ON ALL TABLES IN SCHEMA ml_control TO ingest;
            GRANT SELECT ON control.stream_delivery,control.risk_publication TO ingest;
            GRANT INSERT ON ml_control.prediction_delivery,ml_control.prediction_observation TO ingest;
        """)
        event = dict(
            score=0.6,
            transaction_id="fixture-transaction",
            feature_snapshot_id=str(dataset),
            feature_hash="d" * 64,
            feature_event_time=(stamp - timedelta(hours=2)).isoformat(),
            available_at=(stamp - timedelta(hours=1)).isoformat(),
        )
        row = add("e" * 64, "0.6")
        reference = predictions.observation(row[:4], event, row[-2])
        with postgres.transaction():
            postgres.execute("SET LOCAL ROLE ingest")
            predictions.register(postgres, [row], [], [reference])
            predictions.register(postgres, [row], [], [reference])
            postgres.execute("RESET ROLE")
        assert postgres.execute("""
            SELECT encode(entity_key,'hex'),feature_snapshot_id,encode(feature_sha256,'hex')
            FROM ml_control.prediction_observation
        """).fetchall() == [(reference["entity_key"], dataset, event["feature_hash"])]
        with pytest.raises(ValueError, match="observación comprometida"), postgres.transaction():
            postgres.execute("SET LOCAL ROLE ingest")
            predictions.register(postgres, [row], [], [dict(reference, entity_key="f" * 64)])
        future = add("f" * 64, "0.6")
        proof = predictions.observation(
            future[:4],
            dict(event, available_at=(stamp + timedelta(seconds=1)).isoformat()),
            future[-2],
        )
        with pytest.raises(ValueError, match="observación comprometida"), postgres.transaction():
            postgres.execute("SET LOCAL ROLE ingest")
            predictions.register(postgres, [future], [], [proof])
        assert outcome("f" * 64) is None


def test_replayed_score_identity_is_independent_from_delivery_metadata():
    from pe.axiz.pipelines.jobs.python.streaming.predictions import signature

    event = dict(
        score=0.3, generation=1, emitted_at="early", decision="PASS", feature_hash="a" * 64
    )
    assert signature(event) == signature(
        dict(event, score=0.3000000001, generation=2, emitted_at="later")
    )
    assert signature(event) != signature(dict(event, decision="REVIEW"))
    assert signature(event) != signature(dict(event, feature_hash="b" * 64))
