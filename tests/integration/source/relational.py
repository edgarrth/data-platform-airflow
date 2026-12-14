"""Corte lógico compartido de P06, paginación y marcas UTC de la fuente real."""

import json
import os
import secrets
import subprocess
import time
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier
from uuid import uuid4

import psycopg
import pytest
from pe.axiz.pipelines.jobs.python.ingestion.masters import encode
from pe.axiz.pipelines.jobs.python.ingestion.relational import (
    MASTERS,
    extract_full_consistent,
    incremental,
)
from pe.axiz.pipelines.jobs.python.processing.conformance import history
from psycopg import sql

from infrastructure.init.migrate import migrate
from scripts.evidence import ROOT, record


@pytest.fixture
def source(monkeypatch):
    with TemporaryDirectory(dir=ROOT / "artifacts") as tmp:
        password = secrets.token_hex(24)
        admin = Path(tmp) / "source_admin"
        admin.write_text(password)
        admin.chmod(0o444)
        project = "edep-source-" + uuid4().hex
        monkeypatch.setenv("G0_SOURCE_NETWORK", project + "_source-net")
        cmd = [
            "docker",
            "compose",
            "-p",
            project,
            "-f",
            "infrastructure/compose/postgres-source.yaml",
            "-f",
            "tests/integration/source/compose.yaml",
        ]

        def compose(*args):
            return subprocess.run(
                [*cmd, *args],
                env={**os.environ, "SOURCE_PRIVATE": tmp},
                timeout=100,
                text=True,
                stdout=subprocess.PIPE,
                check=True,
            ).stdout

        try:
            compose("up", "--wait", "-d")
            connection = dict(
                host="127.0.0.1",
                port=int(compose("port", "postgres-source", "5432").split(":")[-1]),
                dbname="source",
                user="postgres",
                password=password,
            )
            with psycopg.connect(**connection, autocommit=True) as db:
                assert migrate(db) == [
                    "V0001__payment_source.sql",
                    "V0002__risk_history.sql",
                    "V0003__reference_history.sql",
                    "V0004__authorization_outbox.sql",
                ]
                assert migrate(db) == []
                reader = secrets.token_hex(24)
                verifier = db.pgconn.encrypt_password(
                    reader.encode(), b"master_reader", b"scram-sha-256"
                )
                db.execute(
                    sql.SQL("CREATE ROLE master_reader LOGIN REPLICATION PASSWORD {}").format(
                        sql.Literal(verifier.decode())
                    )
                )
                db.execute("""GRANT USAGE ON SCHEMA payments TO master_reader;
                   GRANT SELECT ON payments.customers,payments.cards,payments.merchants,payments.terminals TO master_reader;
                   INSERT INTO payments.customers(customer_id,segment,country,monthly_income)
                     SELECT 'c'||i,'retail','PE',12345.60 FROM generate_series(1,5) i;
                   INSERT INTO payments.cards(card_id,customer_id,product,status)
                     SELECT 'tok_'||i,'c'||i,'debit','ACTIVE' FROM generate_series(1,5) i;
                   INSERT INTO payments.merchants(merchant_id,name_synthetic,mcc,status)
                     SELECT 'm'||i,'Synthetic '||i,'5411','ACTIVE' FROM generate_series(1,5) i;
                   INSERT INTO payments.terminals(terminal_id,merchant_id,location_code)
                     SELECT 't'||i,'m'||i,'LIM' FROM generate_series(1,5) i;""")
                yield db, {**connection, "user": "master_reader", "password": reader}
        finally:
            compose("down", "--volumes", "--timeout", "5")


def test_outbox(source):
    from psycopg.types.json import Jsonb

    from infrastructure.init import outbox

    db, _ = source
    auth = dict(
        authorization_id="a1",
        card_id="tok_1",
        merchant_id="m1",
        amount="10.00",
        currency="PEN",
        status="APPROVED",
        source_version=1,
        occurred_at="2026-01-01T00:00:00-05:00",
    )
    payload = outbox.event(auth, "a1")
    db.execute(
        "CREATE TEMP TABLE batch AS SELECT authorization_id,card_id,merchant_id,amount,currency,status,occurred_at,NULL::jsonb payload FROM payments.authorizations WITH NO DATA"
    )
    db.execute(
        "INSERT INTO batch VALUES('a1','tok_1','m1',10,'PEN','APPROVED',%s,%s)",
        (auth["occurred_at"], Jsonb(payload)),
    )
    with pytest.raises(RuntimeError), db.transaction(), db.cursor() as cur:
        outbox.stage(cur, "seed")
        raise RuntimeError
    assert db.execute("SELECT count(*) FROM payments.authorizations").fetchone() == (0,)
    assert db.execute("SELECT count(*) FROM payments.authorization_outbox").fetchone() == (0,)
    for _ in range(2):
        with db.transaction(), db.cursor() as cur:
            outbox.stage(cur, "seed")
    observed = []

    def lose_ack(rows):
        observed.extend(rows)
        raise TimeoutError

    with pytest.raises(TimeoutError):
        outbox.deliver(db, "seed", 1, lambda _: False, lose_ack)
    assert db.execute("SELECT sent_at FROM payments.authorization_outbox").fetchone() == (None,)
    outbox.deliver(db, "seed", 1, lambda _: True, observed.extend)
    outbox.deliver(db, "seed", 1, lambda _: True, observed.extend)
    assert observed == [("a1", payload)]
    assert db.execute("SELECT count(sent_at) FROM payments.authorization_outbox").fetchone() == (1,)
    db.execute("UPDATE payments.customers SET monthly_income=123.45 WHERE customer_id='c1'")
    assert db.execute(
        "SELECT effective_at=updated_at,source_version FROM payments.customers WHERE customer_id='c1'"
    ).fetchone() == (True, 2)


def slot_release_ms(db):
    # El backend puede seguir terminando tras el cierre del socket del cliente.
    start = time.monotonic()
    while time.monotonic() - start < 3:
        if db.execute("SELECT count(*) FROM pg_replication_slots").fetchone() == (0,):
            return round((time.monotonic() - start) * 1000, 2)
        time.sleep(0.02)
    pytest.fail("Slot de replicación retenido después del cierre")


@pytest.mark.parametrize("amount", ["0.00", "9999999999999999.99", "0.01", None])
def test_income_roundtrip(amount):
    value = None if amount is None else Decimal(amount)
    raw = dict(
        customer_id="c1",
        monthly_income=value,
        country="PE",
        segment="retail",
        updated_at="2026-01-01T05:00:00Z",
        source_version=1,
    )
    payload = json.loads(encode([raw]))
    assert payload[0]["monthly_income"] == amount
    assert history("customers", payload)[0]["monthly_income"] == value


@pytest.mark.parametrize("value", ["Infinity", "-Infinity", "NaN"])
def test_reject_nonfinite_income(value):
    with pytest.raises(TypeError, match="Tipo de maestro"):
        encode({"monthly_income": Decimal(value)})


def test_consistency(source):
    db, config = source

    def write():
        db.execute("""UPDATE payments.customers SET segment='changed' WHERE customer_id='c5';
                      UPDATE payments.merchants SET status='PAUSED' WHERE merchant_id='m5'""")

    barrier = Barrier(4, action=write, timeout=12)
    observed = {table: [] for table in MASTERS}

    def collect(table, index, rows):
        if index == 0:
            barrier.wait()
        observed[table].extend(rows)

    cut, point, tables = extract_full_consistent(config, collect, page_size=2, timeout=30)
    customers = json.loads(encode(observed["customers"]))
    assert [row["monthly_income"] for row in customers] == ["12345.60"] * 5
    assert len(tables) == 4 and all(t.pages == 3 and t.rows == 5 for t in tables.values())
    assert all(row["source_version"] == 1 for values in observed.values() for row in values)
    assert db.execute(
        "SELECT segment,source_version FROM payments.customers WHERE customer_id='c5'"
    ).fetchone() == ("changed", 2)
    normal_release = slot_release_ms(db)

    def fail(table, index, rows):
        if table == "cards" and index == 1:
            raise RuntimeError("Página interrumpida")

    with pytest.raises(RuntimeError, match="interrumpida"):
        extract_full_consistent(config, fail, page_size=2)
    failed_release = slot_release_ms(db)
    with psycopg.connect(**config, autocommit=True) as conn:
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute("SELECT * FROM payments.authorizations")
        delta = []

        def page(table, index, rows):
            delta.extend(rows)

        end, result = incremental(
            conn,
            "customers",
            page,
            lower=tables["customers"].last,
            overlap=timedelta(0),
            page_size=1,
        )
        assert (
            result.rows == 1 and delta[0]["customer_id"] == "c5" and delta[0]["source_version"] == 2
        )
        _, empty = incremental(
            conn, "customers", page, lower=result.last, upper=end, overlap=timedelta(0)
        )
        assert not empty.rows
        _, overlap = incremental(conn, "customers", page, lower=result.last, upper=end)
        assert overlap.rows == 5
        db.execute("UPDATE payments.customers SET deleted_at=now() WHERE customer_id='c1'")
        _, deleted = incremental(conn, "customers", page, lower=result.last, overlap=timedelta(0))
        assert deleted.rows == 1 and delta[-1]["deleted_at"]
        with pytest.raises(ValueError):
            incremental(conn, "not_a_source", page)
    record(
        "pg-cut",
        {
            "status": "PASS",
            "scope": "p06_database_snapshot",
            "slot_release_ms": {"success": normal_release, "failure": failed_release},
            "cut_id": str(cut),
            "consistent_point": str(point),
            "tables": len(tables),
            "rows": sum(t.rows for t in tables.values()),
            "overlap_rows": overlap.rows,
            "updates": result.rows,
            "soft_deletes": deleted.rows,
        },
    )


def test_master_dag(source):
    import json

    from scripts.g0_custody import laboratory
    from scripts.g0_rest import airflow, running_sources, save

    db, config = source
    db.execute("""
          INSERT INTO payments.customers(customer_id,segment,country)
              SELECT 'c'||i,'retail','PE' FROM generate_series(6,4000) i;
          INSERT INTO payments.cards(card_id,customer_id,product,status)
              SELECT 'tok_'||i,'c'||i,'debit','ACTIVE' FROM generate_series(6,4000) i;
          INSERT INTO payments.merchants(merchant_id,name_synthetic,mcc,status)
              SELECT 'm'||i,'Synthetic '||i,'5411','ACTIVE' FROM generate_series(6,4000) i;
          INSERT INTO payments.terminals(terminal_id,merchant_id,location_code)
              SELECT 't'||i,'m'||i,'LIM' FROM generate_series(6,4000) i;
    """)
    name = "master_data_ingestion"

    def exercise(cli):
        deadline = time.monotonic() + 120
        while name not in cli("dags", "list", "-o", "json", check=False):
            if time.monotonic() > deadline:
                raise TimeoutError("Sin DAG de maestros")
            time.sleep(2)
        cli("dags", "unpause", name)
        runs = []
        for phase in ("full", "incremental"):
            if phase == "incremental":
                db.execute("UPDATE payments.customers SET segment='changed' WHERE customer_id='c4'")
                cli("dags", "trigger", name)
            deadline = time.monotonic() + 165
            while time.monotonic() < deadline:
                states = json.loads(cli("dags", "list-runs", name, "-o", "json"))
                if any(r["state"] == "failed" for r in states):
                    raise ValueError("Error de ejecución " + phase)
                completed = [
                    r
                    for r in states
                    if r["state"] == "success" and (r.get("run_id") or r["dag_run_id"]) not in runs
                ]
                if completed:
                    run = completed[0].get("run_id") or completed[0]["dag_run_id"]
                    runs.append(run)
                    break
                time.sleep(3)
            else:
                raise TimeoutError(phase)
            tasks = json.loads(cli("tasks", "states-for-dag-run", name, run, "-o", "json"))
            required = {
                "resolve_window",
                "plan_tables",
                "validate.collect_manifests",
                "validate.check_raw_integrity",
                "publish.commit_manifests_and_cursors",
                "publish.emit_asset",
            }
            required.update(
                {"extract_full_consistent"}
                if phase == "full"
                else {"extract." + n for n in MASTERS}
            )
            assert {t["task_id"] for t in tasks if t["state"] == "success"} == required
            print("P06", phase, run, flush=True)
        cli("dags", "pause", name)
        return runs

    with (
        laboratory() as lab,
        lab.connection("platform_control") as conn,
        lab.connection("warehouse") as warehouse,
        running_sources(lab, conn, warehouse, masters=True),
    ):
        save(
            lab.private / "airflow/PG_SOURCE",
            json.dumps(
                dict(
                    conn_type="postgres",
                    schema="source",
                    host="postgres-source",
                    port=5432,
                    login=config["user"],
                    password=config["password"],
                )
            ),
            shared=True,
        )
        runs = airflow(lab, scenario=exercise)
        assert runs[0].startswith("scheduled__")
        assert conn.execute(
            "SELECT count(*),min(version),max(version) FROM control.pipeline_checkpoint"
        ).fetchone() == (4, 2, 2)
        assert conn.execute(
            "SELECT count(*) FROM control.data_publication WHERE dataset='master_data'"
        ).fetchone() == (2,)
        starts = conn.execute("""SELECT a.route,a.started_at,a.finished_at,a.record_count,a.page_count FROM control.source_ingestion_observation a
            JOIN control.extraction_window w USING(batch_id) WHERE w.checkpoint_version=1""").fetchall()
        assert len(starts) == 4 and all(r[3:] == (4000, 4) for r in starts)
        parallel = any(a[0] != b[0] and a[1] < b[2] and b[1] < a[2] for a in starts for b in starts)
        assert parallel
        record(
            "masters",
            {
                "scope": "p06_scheduled_full_manual_delta",
                "status": "PASS",
                "runs": runs,
                "tables": 4,
                "records_per_run": 16000,
                "checkpoints": 4,
                "parallel_delta": parallel,
            },
        )


def test_atomic_cut(source):
    from pe.axiz.pipelines.jobs.python.ingestion import masters
    from pe.axiz.pipelines.jobs.python.ingestion.bronze import StaleAttempt

    from scripts.g0_custody import laboratory
    from scripts.g0_rest import running_sources

    _, config = source
    with (
        laboratory() as lab,
        lab.connection("platform_control") as control,
        lab.connection("warehouse") as warehouse,
        running_sources(lab, control, warehouse, masters=True) as (s3, _, _, _),
        lab.connection("platform_control", admin=True) as worker,
    ):
        worker.execute("SET ROLE rest_ingest")
        window = masters.resolve(worker, config, "first")
        with pytest.raises(StaleAttempt):
            masters.resolve(worker, config, "second")
        refs = masters.extract(worker, s3, config, window, page_size=2)
        with pytest.raises(ValueError):
            masters.publish(worker, s3, window, refs[:-1])
        with pytest.raises(ValueError):
            masters.publish(worker, s3, window, [*refs[:-1], refs[0]])
        with pytest.raises(ValueError):
            masters.publish(worker, s3, window, [*refs[:-1], {**refs[-1], "sha256": "0" * 64}])
        control.execute(
            "ALTER TABLE control.metadata_outbox ADD CONSTRAINT fail_write CHECK (false)"
        )
        with pytest.raises(psycopg.errors.CheckViolation):
            masters.publish(worker, s3, window, refs)
        assert control.execute("""SELECT (SELECT count(*) FROM control.pipeline_checkpoint),
          (SELECT count(*) FROM control.data_publication),
          (SELECT count(*) FROM control.source_ingestion_observation)""").fetchone() == (0, 0, 0)
        control.execute("ALTER TABLE control.metadata_outbox DROP CONSTRAINT fail_write")
        receipt = masters.publish(worker, s3, window, refs)
        assert receipt["count"] == 20
        confirmed = masters.resolve(worker, config, "first")
        assert masters.publish(worker, s3, confirmed, []) == receipt
        assert control.execute(
            "SELECT count(*) FROM control.pipeline_checkpoint WHERE version=1"
        ).fetchone() == (4,)
        assert control.execute("SELECT count(*) FROM control.metadata_outbox").fetchone() == (1,)
