"""Inyección de fallos con DDL real y transacción descartada al finalizar."""

import io
import json
from uuid import uuid4

from pe.axiz.pipelines.jobs.python.streaming import dispatch, signals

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


def exercise():
    assert set(streaming.INPUTS) == set(signals.ROUTES)
    generation = uuid4()
    s3 = Objects()
    broker = Broker()
    with pg("platform_control", "postgres", "pg_admin") as db, db.transaction(force_rollback=True):
        # Los tests no confirman ni consumen ventanas permanentes.
        db.execute("SET LOCAL lock_timeout='3s'")
        db.execute("SET LOCAL statement_timeout='30s'")
        assert db.autocommit
        db.execute("SET LOCAL ROLE stream_writer")
        topic = "payments.events.v1"
        rows = [json.dumps(dict(topic=topic, partition=0, offset=i)) for i in range(50001)]
        streaming.commit(db, s3, generation, topic, rows)
        streaming.commit(db, s3, generation, topic, rows)
        counts = db.execute(
            "SELECT record_count FROM control.stream_window WHERE generation=%s ORDER BY record_count",
            (generation,),
        ).fetchall()
        assert counts == [(1,), (50000,)]
        db.execute(
            "UPDATE control.stream_window SET opened_at=now()-interval '2 hours' WHERE generation=%s AND closed_at IS NULL",
            (generation,),
        )
        streaming.expire(db, 3600)
        db.execute("SET LOCAL ROLE ingest")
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
        assert dispatch.claim(db, [first], "owner-a")
        assert not dispatch.claim(db, [first], "owner-b")
        db.execute(
            "UPDATE control.transport_outbox SET claimed_at=now()-interval '10 minutes' WHERE window_id=%s",
            (first["window_id"],),
        )
        assert dispatch.claim(db, [first], "owner-b")
        try:
            dispatch.acknowledge(db, [first], "owner-a")
        except ValueError:
            pass
        else:
            raise AssertionError("El owner vencido confirmó")
        dispatch.acknowledge(db, [first], "owner-b")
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
        db.execute("SET LOCAL ROLE stream_writer")
        for index in range(33):
            row = json.dumps(dict(topic=topic, partition=1, offset=index))
            streaming.commit(db, s3, generation, topic, [row])
            db.execute(
                "UPDATE control.stream_window SET opened_at=now()-interval '2 hours' WHERE generation=%s AND closed_at IS NULL",
                (generation,),
            )
            streaming.expire(db, 3600)
        db.execute("SET LOCAL ROLE ingest")
        healthy = [x for x in dispatch.pending(db) if x["generation"] == str(generation)]
        assert len(healthy) == 33
        for item in healthy:
            dispatch.verify(db, s3, item)
        print(
            "PASS: roles stream_writer e ingest, 50001 posiciones, reentrega, dos cierres, ACK, lease, cuarentena y 33 ventanas sanas"
        )


if __name__ == "__main__":
    exercise()
