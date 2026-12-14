"""Relectura de cada partición sin confirmar offsets ni alterar el checkpoint Spark."""

import base64
import hashlib
import json
import os
from contextlib import closing
from uuid import UUID, uuid4

from confluent_kafka import Consumer, TopicPartition
from pe.axiz.pipelines.jobs.python.bronze_paths import check_stream_key
from pe.axiz.pipelines.jobs.python.streaming.signals import MAX_BYTES

from infrastructure.init.runtime import kafka, pg, secret
from scripts.lakehouse import catalog


def decode(value):
    return None if value is None else base64.b64decode(value, validate=True)


def replay(db, storage, consumer, generation):
    summary = []
    streams = db.execute(
        """SELECT topic,partition_id,min(kafka_offset),max(kafka_offset),count(*)
        FROM control.stream_delivery WHERE generation=%s GROUP BY topic,partition_id ORDER BY topic,partition_id""",
        (generation,),
    ).fetchall()
    if not streams:
        raise ValueError("No hay entregas")
    for topic, part, first, last, total in streams:
        tp = TopicPartition(topic, part, first)
        low, high = consumer.get_watermark_offsets(tp, timeout=12)
        if high <= last:
            raise RuntimeError("Fin de partición anterior a la última entrega")
        if low <= last:
            consumer.assign([TopicPartition(topic, part, max(low, first))])
        archived = 0
        prior = None
        verified = 0
        rows = db.execute(
            """SELECT kafka_offset,manifest,digest,ordinal FROM control.stream_delivery
          WHERE generation=%s AND topic=%s AND partition_id=%s ORDER BY kafka_offset""",
            (generation, topic, part),
        )
        for offset, path, digest, ordinal in rows:
            if prior != path:
                check_stream_key(path, generation, topic, digest)
                with closing(storage.get_object(Bucket="bronze", Key=path)["Body"]) as stream:
                    data = stream.read(MAX_BYTES + 1)
                if hashlib.sha256(data).digest() != digest:
                    raise ValueError("Fragmento Bronze no verificable")
                lines = data.splitlines()
                prior = path
            row = json.loads(lines[ordinal])
            if (row["topic"], row["partition"], row["offset"]) != (topic, part, offset):
                raise ValueError("Entrega Bronze desplazada")
            if offset < low:
                archived += 1
                continue
            msg = consumer.poll(15)
            if msg is None or msg.error():
                raise RuntimeError(f"Kafka sin registro en {topic}/{part}/{offset}")
            expected = (topic, part, offset)
            if (msg.topic(), msg.partition(), msg.offset()) != expected or (
                row["topic"],
                row["partition"],
                row["offset"],
            ) != expected:
                raise ValueError("Entrega ausente o desplazada")
            if (
                msg.key() != decode(row["key"])
                or msg.value() != decode(row["value"])
                or (msg.headers() or [])
                != [(h["key"], decode(h["value"])) for h in row.get("headers") or []]
            ):
                raise ValueError("Bytes divergentes entre Kafka y Bronze")
            verified += 1
        if verified + archived != total:
            raise ValueError("Partición incompleta")
        summary.append(
            dict(
                topic=topic,
                partition=part,
                first=first,
                last=last,
                verified=verified,
                archive_only=archived,
                log_start=low,
            )
        )
    return summary


def main():
    generation = UUID(os.environ["EDEP_PROJECT_ID"])
    credentials = json.loads(secret("stream_storage"))
    catalog.STORAGE = "http://rustfs:9000"
    storage = catalog.storage(
        dict(
            AccessKeyId=credentials["login"],
            SecretAccessKey=credentials["password"],
            SessionToken=credentials["extra"]["session_token"],
        )
    )
    config = {
        **kafka("stream"),
        "group.id": "edep-replay-" + uuid4().hex,
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "auto.offset.reset": "error",
        "isolation.level": "read_committed",
        "queued.max.messages.kbytes": 4096,
    }
    with (
        closing(storage),
        pg("platform_control", "stream_writer") as db,
        closing(Consumer(config)) as consumer,
        db.transaction(),
    ):
        db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        result = replay(db, storage, consumer, generation)
    archived = sum(r["archive_only"] for r in result)
    print(
        json.dumps(
            dict(
                generation=str(generation),
                partitions=result,
                verified=sum(r["verified"] for r in result),
                archive_only=archived,
                status="PARTIAL" if archived else "PASS",
            )
        )
    )
    if archived:
        raise SystemExit(
            "Retención parcial. Sólo Bronze para los offsets anteriores al inicio del log"
        )


if __name__ == "__main__":
    main()
