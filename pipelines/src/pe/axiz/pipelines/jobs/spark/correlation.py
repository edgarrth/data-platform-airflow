"""Cruce analítico de dos flujos Bronze. Un corte cerrado y un sink por ensayo."""

import base64
import json
from collections import defaultdict
from datetime import datetime
from uuid import uuid4

from ..python.processing.conformance import currency, money, utc
from ..python.processing.plans import digest

SCHEMA = (
    "event_id STRING, authorization_id STRING, occurred_at TIMESTAMP, currency STRING, cents BIGINT"
)
STREAMS = ("authorizations", "payments")


def project(event):
    payload = event.get("payload", event)
    if not event["event_id"] or not event["authorization_id"] or event["schema_version"] != 1:
        raise ValueError("Evento sin identidad o contrato")
    return dict(
        event_id=event["event_id"],
        authorization_id=event["authorization_id"],
        occurred_at=utc(event["occurred_at"], event).isoformat(),
        currency=currency(payload),
        cents=int(money(payload["amount"], payload) * 100),
    )


def capture(db, source, sink, prefix):
    from ..python.streaming.dispatch import records

    streams = {}
    refs = {}
    for name in STREAMS:
        topic = name + ".events.v1"
        windows = db.execute(
            """SELECT w.window_id,w.generation,w.record_count FROM control.stream_window w
            JOIN control.transport_outbox o USING(window_id)
            WHERE w.dataset=%s AND o.dispatched_at IS NOT NULL AND o.quarantined_at IS NULL
            ORDER BY w.closed_at,w.window_id LIMIT 12""",
            (topic,),
        ).fetchall()
        events = {}
        refs[name] = []
        count = 0
        for key, generation, size in windows:
            if count + size > 50000:
                break
            count += size
            refs[name].append(str(key))
            item = dict(window_id=str(key), generation=str(generation), dataset=topic)
            for row in records(db, source, item):
                event = project(json.loads(base64.b64decode(row["value"], validate=True)))
                if events.setdefault(event["event_id"], event) != event:
                    raise ValueError("Contradicción de clave en el corte de correlación")
        if not events:
            raise ValueError("Falta el flujo " + topic)
        streams[name] = list(events.values())
        sink.put_object(
            Bucket="format-lab",
            Key=f"{prefix}/{name}/events.json",
            Body="".join(json.dumps(e) + "\n" for e in streams[name]).encode(),
            IfNoneMatch="*",
        )
    return refs, streams


def oracle(authorizations, payments):
    groups = defaultdict(list)
    for auth in authorizations:
        groups[auth["authorization_id"]].append(auth)

    def stamp(row):
        return datetime.fromisoformat(row["occurred_at"])

    return sorted(
        (p["event_id"], a["event_id"], p["currency"], p["cents"])
        for p in payments
        for a in groups[p["authorization_id"]]
        if 0 <= (stamp(p) - stamp(a)).total_seconds() <= 300 and p["currency"] == a["currency"]
    )


def execute(spark, root, streams, *, catalog="lake"):
    from pyspark.sql.functions import expr

    if catalog not in ("lake", "local"):
        raise ValueError("Catálogo de prueba desconocido")
    expected = oracle(**streams)
    if not expected:
        raise ValueError("No hay coincidencias para comprobar el sink")

    def read(name, alias):
        return (
            spark.readStream.schema(SCHEMA)
            .option("mode", "FAILFAST")
            .json(f"{root}/{name}")
            .withWatermark("occurred_at", "20 seconds")
            .alias(alias)
        )

    result = (
        read("payments", "p")
        .join(
            read("authorizations", "a"),
            expr("""p.authorization_id=a.authorization_id AND p.currency=a.currency
        AND p.occurred_at>=a.occurred_at AND p.occurred_at<=a.occurred_at + INTERVAL 5 MINUTES"""),
        )
        .selectExpr(
            "p.event_id payment_event_id",
            "a.event_id authorization_event_id",
            "p.currency",
            "p.cents",
        )
    )
    table = catalog + ".lab.payment_authorizations_" + uuid4().hex
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {catalog}.lab")
    spark.sql(f"""CREATE TABLE {table} (payment_event_id STRING,authorization_event_id STRING,
        currency STRING,cents BIGINT) USING iceberg TBLPROPERTIES ('format-version'='2')""")
    query = (
        result.writeStream.format("iceberg")
        .outputMode("append")
        .option("checkpointLocation", root + "/correlation-checkpoint")
        .trigger(availableNow=True)
        .toTable(table)
    )
    try:
        if not query.awaitTermination(420):
            raise TimeoutError("Cruce temporal incompleto")
        progress = [json.loads(r.json) for r in query.recentProgress]
    finally:
        if query.isActive:
            query.stop()
    snapshot = spark.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name='main'").first()[0]
    actual = sorted(
        tuple(r) for r in spark.sql(f"SELECT * FROM {table} VERSION AS OF {snapshot}").collect()
    )
    operators = [op for p in progress for op in p["stateOperators"]]
    if (
        not operators
        or actual != expected
        or sum(p["numInputRows"] for p in progress) != sum(map(len, streams.values()))
    ):
        raise ValueError("Diferencias entre correlación en microbatch y por lotes")
    return dict(
        table=table,
        snapshot=snapshot,
        query_id=str(query.id),
        matched=len(actual),
        payment_count=len(streams["payments"]),
        authorization_count=len(streams["authorizations"]),
        unmatched_payments=len(streams["payments"]) - len({r[0] for r in actual}),
        watermark=progress[-1]["eventTime"].get("watermark"),
        dropped_by_watermark=sum(op["numRowsDroppedByWatermark"] for op in operators),
        max_state_bytes=max(op["memoryUsedBytes"] for op in operators),
        checksum=digest(actual).hex(),
    )
