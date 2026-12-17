"""Inyección de fallos con DDL real y transacción descartada al finalizar."""

import io
import json
from datetime import UTC, datetime, timedelta
from uuid import uuid4

from pe.axiz.pipelines.jobs.python.streaming import dispatch, signals
from pe.axiz.pipelines.jobs.python.streaming.window_policy import WindowPolicy
from psycopg.types.json import Jsonb

from infrastructure.init import streaming
from infrastructure.init.runtime import pg


class Objects:
    def __init__(self):
        self.data = {}

    def put_object(self, *, Bucket, Key, Body, ContentType):
        assert ContentType == "application/x-ndjson"
        assert Bucket == "bronze"
        self.data[Key] = Body

    def get_object(self, *, Bucket, Key):
        assert Bucket == "bronze"
        return {"Body": io.BytesIO(self.data[Key])}


class Broker:
    def __init__(self):
        self.keys = []

    def produce(self, topic, *, key, value, on_delivery):
        assert topic == "data.pipeline.events.v1" and key == json.loads(value)["window_id"]
        self.keys.append(key)
        on_delivery(None, None)

    def flush(self, _timeout):
        return 0


def expect_rejected(action, db, items, owner):
    try:
        action(db, items, owner)
    except ValueError:
        return
    raise AssertionError("La reserva vencida o sustituida sigue vigente")


def verify_silver_consumption(db, good, quarantined):
    db.execute("SET LOCAL ROLE NONE")
    earliest = datetime.now(UTC)
    for index, committed in enumerate((earliest, earliest + timedelta(seconds=1))):
        plan = uuid4()
        db.execute(
            """INSERT INTO control.silver_plan(plan_id,dataset,inputs,input_hash)
               VALUES(%s,'payments',%s,sha256(%s))""",
            (plan, Jsonb({"streams": {"payments": [good, quarantined]}}), f"stream-test-{index}"),
        )
        db.execute(
            """INSERT INTO control.silver_commit(plan_id,snapshots,counts,checksum,committed_at)
               VALUES(%s,'{}','{}',sha256('fixture'),%s)""",
            (plan, committed),
        )
    assert db.execute(
        "SELECT consumed_at FROM control.stream_window WHERE window_id=%s", (good["window_id"],)
    ).fetchone() == (earliest,)
    assert db.execute(
        "SELECT consumed_at FROM control.stream_window WHERE window_id=%s",
        (quarantined["window_id"],),
    ).fetchone() == (None,)


def exercise(db, policy):
    assert set(streaming.INPUTS) == set(signals.ROUTES)
    generation = uuid4()
    s3 = Objects()
    broker = Broker()
    with db.transaction(force_rollback=True):
        # Los tests no confirman ni consumen ventanas permanentes.
        db.execute("SET LOCAL lock_timeout='3s'")
        db.execute("SET LOCAL statement_timeout='30s'")
        assert db.autocommit
        db.execute("SET LOCAL ROLE stream_writer")
        topic = "payments.events.v1"
        rows = [json.dumps(dict(topic=topic, partition=0, offset=i)) for i in range(50001)]
        streaming.commit(db, s3, generation, topic, rows, policy.records)
        streaming.commit(db, s3, generation, topic, rows, policy.records)
        counts = db.execute(
            "SELECT record_count FROM control.stream_window WHERE generation=%s ORDER BY record_count",
            (generation,),
        ).fetchall()
        assert counts == [(1,), (policy.records,)]
        db.execute("SET LOCAL ROLE NONE")
        db.execute(
            "UPDATE control.stream_window SET opened_at=now()-interval '2 hours' WHERE generation=%s AND closed_at IS NULL",
            (generation,),
        )
        db.execute("SET LOCAL ROLE ingest")
        assert policy.expire(db) == 1
        assert policy.expire(db) == 0
        assert db.execute(
            "SELECT reason FROM control.stream_window WHERE generation=%s ORDER BY reason",
            (generation,),
        ).fetchall() == [("TIME",), ("VOLUME",)]
        items = [x for x in dispatch.pending(db) if x["generation"] == str(generation)]
        assert len(items) == 2
        first, last = items
        db.execute("SET LOCAL ROLE stream_writer")
        try:
            with db.transaction():
                streaming.announce(db, broker)
                raise OSError("Caída tras el ACK")
        except OSError:
            pass
        streaming.announce(db, broker)
        for item in items:
            assert broker.keys.count(item["window_id"]) == 2
        db.execute("SET LOCAL ROLE ingest")
        assert len(dispatch.verify(db, s3, first)) == 1
        old = dispatch.claim(db, [first], "owner-a")
        assert old
        dispatch.renew_claim(db, old, "owner-a")
        assert not dispatch.claim(db, [first], "owner-b")
        db.execute(
            "UPDATE control.transport_outbox SET claimed_at=now()-interval '10 minutes' WHERE window_id=%s",
            (first["window_id"],),
        )
        expect_rejected(dispatch.renew_claim, db, old, "owner-a")
        expect_rejected(dispatch.acknowledge, db, old, "owner-a")
        recovered = dispatch.claim(db, [first], "owner-b")
        assert recovered[0]["claim_epoch"] == old[0]["claim_epoch"] + 1
        retry = dispatch.claim(db, [first], "owner-b")
        assert retry[0]["claim_epoch"] == recovered[0]["claim_epoch"] + 1
        expect_rejected(dispatch.renew_claim, db, recovered, "owner-b")
        expect_rejected(dispatch.acknowledge, db, recovered, "owner-b")
        db.execute(
            """UPDATE control.transport_outbox
            SET claimed_at=clock_timestamp()-interval '4 minutes 55 seconds' WHERE window_id=%s""",
            (first["window_id"],),
        )
        dispatch.renew_claim(db, retry, "owner-b")
        assert db.execute(
            """SELECT claim_epoch,claimed_at>clock_timestamp()-interval '5 seconds'
            FROM control.transport_outbox WHERE window_id=%s""",
            (first["window_id"],),
        ).fetchone() == (retry[0]["claim_epoch"], True)
        assert dispatch.acknowledge(db, retry, "owner-b") == 1
        assert dispatch.acknowledge(db, retry, "owner-b") == 1
        assert not dispatch.claim(db, [first], "owner-c")
        damaged = next(iter(s3.data))
        s3.data[damaged] = b"bad"
        try:
            dispatch.verify(db, s3, last)
        except ValueError:
            pass
        else:
            raise AssertionError("Integridad ignorada")
        assert last not in dispatch.pending(db)
        assert db.execute(
            "SELECT failure_reason FROM control.transport_outbox WHERE window_id=%s",
            (last["window_id"],),
        ).fetchone() == ("INTEGRITY_FAILURE",)
        verify_silver_consumption(db, first, last)
        db.execute("SET LOCAL ROLE stream_writer")
        for index in range(33):
            row = json.dumps(dict(topic=topic, partition=1, offset=index))
            streaming.commit(db, s3, generation, topic, [row], policy.records)
            db.execute("SET LOCAL ROLE NONE")
            db.execute(
                "UPDATE control.stream_window SET opened_at=now()-interval '2 hours' WHERE generation=%s AND closed_at IS NULL",
                (generation,),
            )
            db.execute("SET LOCAL ROLE stream_writer")
            assert policy.expire(db) == 1
        db.execute("SET LOCAL ROLE ingest")
        healthy = [x for x in dispatch.pending(db) if x["generation"] == str(generation)]
        assert len(healthy) == 33
        for item in healthy:
            dispatch.verify(db, s3, item)
        print(
            "PASS: roles stream_writer e ingest, 50001 posiciones, reentrega, dos cierres, ACK, lease, cuarentena y 33 ventanas sanas"
        )


if __name__ == "__main__":
    with pg("platform_control", "postgres", "pg_admin") as conn:
        exercise(conn, WindowPolicy.load())
