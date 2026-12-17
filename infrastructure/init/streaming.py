"""Spark Structured Streaming. Conserva los bytes de cada entrega, incluso tombstones."""

import hashlib
import json
import os
import re
from collections import defaultdict
from pathlib import Path
from uuid import UUID, uuid4

from pe.axiz.pipelines.jobs.python.bronze_paths import stream_key
from pe.axiz.pipelines.jobs.python.streaming.signals import ROUTES, fragments
from pe.axiz.pipelines.jobs.python.streaming.window_policy import WindowPolicy
from psycopg.types.json import Jsonb

from infrastructure.init.events import TOPICS
from infrastructure.init.runtime import secret, stream_transaction
from scripts.lakehouse import catalog

INPUTS = [
    topic for topic in TOPICS if topic.startswith(("cdc.", "payments.", "authorizations.", "risk."))
]
HEARTBEAT = Path("/tmp/streaming.live")


def announce(db, producer):
    # La caída tras un ACK puede repetir el aviso. Se conserva la identidad de ventana.
    with db.transaction():
        items = db.execute("""SELECT o.window_id,o.event_type,w.dataset,w.generation
           FROM control.transport_outbox o JOIN control.stream_window w USING(window_id)
           WHERE quarantined_at IS NULL AND dispatched_at IS NULL AND (sent_at IS NULL OR sent_at<now()-interval '5 minutes')
             AND (claimed_at IS NULL OR claimed_at<now()-interval '5 minutes')
           ORDER BY sent_at NULLS FIRST,created_at LIMIT 32 FOR UPDATE OF o SKIP LOCKED""").fetchall()
        if not items:
            return
        errors = []
        for window, kind, dataset, generation in items:
            body = dict(
                window_id=str(window),
                type=kind,
                dataset=dataset,
                generation=str(generation),
                schema_version=1,
            )
            producer.produce(
                "data.pipeline.events.v1",
                key=str(window),
                value=json.dumps(body),
                on_delivery=lambda err, _msg: errors.append(err.code()) if err else None,
            )
        if producer.flush(10) or errors:
            raise RuntimeError("Aviso pendiente de confirmación")
        ids = [row[0] for row in items]
        db.execute(
            "UPDATE control.transport_outbox SET sent_at=clock_timestamp(),attempts=attempts+1 WHERE window_id=ANY(%s)",
            (ids,),
        )
        db.execute(
            "UPDATE control.stream_window SET notified_at=clock_timestamp() WHERE window_id=ANY(%s)",
            (ids,),
        )


def commit(db, storage, generation, topic, records, max_records):
    for chunk in fragments(records):
        commit_fragment(db, storage, generation, topic, chunk, max_records)


def commit_fragment(db, storage, generation, topic, records, max_records):
    raw = ("\n".join(records) + "\n").encode()
    digest = hashlib.sha256(raw).digest()
    key = stream_key(generation, topic, digest)
    storage.put_object(Bucket="bronze", Key=key, Body=raw, ContentType="application/x-ndjson")
    with db.transaction():
        db.execute(
            "SELECT pg_advisory_xact_lock(hashtextextended(%s,0))", (str(generation) + topic,)
        )
        db.execute(
            "CREATE TEMP TABLE incoming(part integer,off bigint,ordinal integer) ON COMMIT DROP"
        )
        with db.cursor().copy("COPY incoming FROM STDIN") as copy:
            for index, record in enumerate(records):
                item = json.loads(record)
                copy.write_row((item["partition"], item["offset"], index))
        missing = db.execute(
            """SELECT i.part,i.off,i.ordinal FROM incoming i
            WHERE NOT EXISTS(SELECT FROM control.stream_delivery d WHERE d.generation=%s AND d.topic=%s AND d.partition_id=i.part AND d.kafka_offset=i.off)
            ORDER BY i.part,i.off""",
            (generation, topic),
        ).fetchall()
        db.execute("DROP TABLE pg_temp.incoming")
        while missing:
            window = db.execute(
                "SELECT window_id,record_count,offsets FROM control.stream_window WHERE generation=%s AND dataset=%s AND closed_at IS NULL FOR UPDATE",
                (generation, topic),
            ).fetchone()
            if not window:
                window = (uuid4(), 0, {})
                db.execute(
                    "INSERT INTO control.stream_window(window_id,dataset,generation) VALUES (%s,%s,%s)",
                    (window[0], topic, generation),
                )
            identity, count, offsets = window
            remaining = max(0, max_records - count)
            rows, missing = missing[:remaining], missing[remaining:]
            with db.cursor().copy(
                "COPY control.stream_delivery(generation,topic,partition_id,kafka_offset,window_id,manifest,digest,ordinal) FROM STDIN"
            ) as copy:
                for partition, offset, ordinal in rows:
                    bounds = offsets.setdefault(str(partition), [offset, offset])
                    bounds[0] = min(bounds[0], offset)
                    bounds[1] = max(bounds[1], offset)
                    copy.write_row(
                        (generation, topic, partition, offset, identity, key, digest, ordinal)
                    )
            count += len(rows)
            full = count >= max_records
            db.execute(
                """UPDATE control.stream_window SET record_count=%s,offsets=%s,
                closed_at=CASE WHEN %s THEN clock_timestamp() END,reason=CASE WHEN %s THEN 'VOLUME' END WHERE window_id=%s""",
                (count, Jsonb(offsets), full, full, identity),
            )


def main():
    from confluent_kafka import KafkaException, Producer
    from pyspark.sql import SparkSession

    from infrastructure.init.runtime import kafka

    if set(INPUTS) != set(ROUTES):
        raise ValueError("Rutas de streaming sin registrar")
    password = secret("kafka_stream")
    if not re.fullmatch("[0-9a-f]{64}", password):
        raise ValueError("Formato JAAS incorrecto")
    generation = UUID(os.environ["EDEP_PROJECT_ID"])
    producer = Producer({**kafka("stream"), "enable.idempotence": True, "message.timeout.ms": 8000})
    policy = WindowPolicy.load()
    credentials = json.loads(secret("stream_storage"))
    catalog.STORAGE = "http://rustfs:9000"
    storage = catalog.storage(
        dict(
            AccessKeyId=credentials["login"],
            SecretAccessKey=credentials["password"],
            SessionToken=credentials["extra"]["session_token"],
        )
    )
    print("spark-streaming dependencias lista", flush=True)
    spark = SparkSession.builder.appName("edep-bronze").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    print("spark-streaming sesion lista", flush=True)

    def batch(frame, _epoch):
        groups = defaultdict(list)
        for row in frame.selectExpr(
            "topic", "to_json(struct(*),map('ignoreNullFields','false')) AS record"
        ).toLocalIterator():
            groups[row.topic].append(row.record)

        def persist(db):
            for topic, records in groups.items():
                commit(db, storage, generation, topic, records, policy.records)

        stream_transaction(persist)
        HEARTBEAT.touch()

    options = {
        "kafka.bootstrap.servers": os.getenv("EDEP_KAFKA", "kafka:9092"),
        "kafka.security.protocol": "SASL_PLAINTEXT",
        "kafka.sasl.mechanism": "PLAIN",
        "kafka.sasl.jaas.config": 'org.apache.kafka.common.security.plain.PlainLoginModule required username="stream" password="'
        + password
        + '";',
        "subscribe": ",".join(INPUTS),
        "startingOffsets": "earliest",
        "failOnDataLoss": "true",
        "kafka.isolation.level": "read_committed",
        "includeHeaders": "true",
        "maxOffsetsPerTrigger": "5000",
    }
    source = spark.readStream.format("kafka").options(**options).load()
    print("spark-streaming entrada-kafka lista", flush=True)
    query = (
        source.writeStream.foreachBatch(batch)
        .option("checkpointLocation", "/var/lib/spark/checkpoints/" + str(generation))
        .trigger(processingTime=os.getenv("STREAM_MICROBATCH_INTERVAL", "2 seconds"))
        .start()
    )
    print("spark-streaming consulta lista", flush=True)

    def maintain(db):
        policy.expire(db)
        db.execute(
            """INSERT INTO control.engine_heartbeat(engine,generation,details) VALUES ('spark',%s,%s)
                    ON CONFLICT(engine) DO UPDATE SET last_seen=clock_timestamp(),generation=excluded.generation,details=excluded.details""",
            (generation, Jsonb({"query": str(query.id), "running": query.isActive})),
        )
        try:
            announce(db, producer)
        except (RuntimeError, KafkaException, BufferError):
            print("Aviso de ventana pendiente. Se reintentará en la próxima ronda", flush=True)

    try:
        while not query.awaitTermination(10):
            stream_transaction(maintain)
            if not query.status["isTriggerActive"]:
                HEARTBEAT.touch()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
