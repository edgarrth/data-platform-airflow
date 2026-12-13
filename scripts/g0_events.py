"""Prueba aislada de Kafka KRaft y la réplica rs0, sin simular conectores CDC."""

import base64
import os
import secrets
import subprocess
import time
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from confluent_kafka import Consumer, Producer, TopicPartition
from pymongo import MongoClient
from pymongo.errors import OperationFailure

from infrastructure.init.events import DB, TOPICS, configure, topics
from scripts.evidence import ROOT, record

TOPIC = "payments.replay.v1"


def check_pages(writer, reader):
    from datetime import UTC, datetime, timedelta

    from bson import Decimal128, decode_all
    from pe.axiz.pipelines.jobs.python.ingestion.documents import snapshot

    collection = writer[DB].investigations
    instant = datetime(2026, 1, 1, tzinfo=UTC)
    collection.insert_many(
        [{"_id": f"id-{i}", "updated_at": instant, "amount": Decimal128("12.34")} for i in range(6)]
    )
    records = []

    def collect(index, data):
        records.extend(decode_all(data))
        if index == 0:
            collection.update_one(
                {"_id": "id-5"},
                {"$set": {"amount": Decimal128("33.00")}, "$currentDate": {"updated_at": True}},
            )

    full = snapshot(reader, "investigations", collect, mode="snapshot", page_size=2)
    if full.count != 6 or full.pages != 3 or records[-1]["amount"] != Decimal128("12.34"):
        raise ValueError("Corte BSON inconsistente")
    changes = []
    delta = snapshot(
        reader,
        "investigations",
        lambda _, data: changes.extend(decode_all(data)),
        mode="incremental",
        checkpoint=full.last,
        overlap=timedelta(0),
        page_size=2,
    )
    if delta.count != 1 or changes[0]["amount"] != Decimal128("33.00"):
        raise ValueError("Delta BSON incorrecto")
    empty = snapshot(
        reader,
        "investigations",
        lambda *_: None,
        mode="incremental",
        checkpoint=delta.last,
        overlap=timedelta(0),
    )
    if empty.count or empty.last != delta.last:
        raise ValueError("Avance de cursor en lectura vacía")


def check_mongo(port, credentials, after_restart):
    def client(role):
        return MongoClient(
            "127.0.0.1",
            port,
            username="edep_admin" if role == "root" else "source_" + role,
            password=credentials[role],
            authSource="admin" if role == "root" else DB,
            directConnection=True,
            serverSelectionTimeoutMS=12000,
            socketTimeoutMS=20000,
        )

    with client("root") as admin:
        configure(admin, credentials)
    with client("seed") as writer, client("cdc") as observer, client("poll") as poll:
        collection = writer[DB].disputes
        if after_restart:
            if poll[DB].disputes.count_documents({"_id": "persistent"}) != 1:
                raise ValueError("Datos de Mongo no persistidos")
            return
        collection.insert_one({"_id": "persistent", "status": "OPEN", "source_version": 1})
        check_pages(writer, poll)
        with observer[DB].disputes.watch(
            full_document="required", full_document_before_change="required", max_await_time_ms=500
        ) as stream:
            collection.insert_one({"_id": "case", "status": "OPEN", "source_version": 1})
            for status in ("PROCESSING", "CLOSED"):
                collection.update_one(
                    {"_id": "case"},
                    {
                        "$set": {"status": status},
                        "$inc": {"source_version": 1},
                        "$currentDate": {"updated_at": True},
                    },
                )
            collection.delete_one({"_id": "case"})
            results = []
            deadline = time.monotonic() + 12
            while len(results) < 4 and time.monotonic() < deadline:
                event = stream.try_next()
                if event:
                    results.append(
                        (
                            event["operationType"],
                            (event.get("fullDocumentBeforeChange") or {}).get("source_version"),
                            (event.get("fullDocument") or {}).get("source_version"),
                        )
                    )
            if results != [
                ("insert", None, 1),
                ("update", 1, 2),
                ("update", 2, 3),
                ("delete", 3, None),
            ]:
                raise ValueError("Imágenes de la fuente incompatibles")
        for reader in (observer, poll):
            try:
                reader[DB].disputes.insert_one({"_id": "denied"})
            except OperationFailure as err:
                if err.code != 13:
                    raise
            else:
                raise ValueError("El lector tiene permisos de escritura")


def run(folder, evidence):
    cluster = base64.urlsafe_b64encode(uuid4().bytes).decode().rstrip("=")
    passwords = {
        r: secrets.token_hex(24)
        for r in ("root", "seed", "poll", "catalog", "cdc", "broker", "admin")
    }
    broker = passwords["broker"]
    files = {
        "mongo_key": secrets.token_urlsafe(48).replace("-", "a").replace("_", "b"),
        "mongo_admin": passwords["root"],
        "kafka_jaas": "KafkaServer { org.apache.kafka.common.security.plain.PlainLoginModule required "
        f'username="broker" password="{broker}" user_broker="{broker}" user_admin="{passwords["admin"]}"; }};',
    }
    for name, value in files.items():
        path = folder / name
        path.write_text(value)
        path.chmod(0o444 if name == "kafka_jaas" else 0o600)
    command = [
        "docker",
        "compose",
        "-p",
        "edep-events-" + uuid4().hex,
        "-f",
        "infrastructure/compose/events.yaml",
        "-f",
        "tests/integration/events/compose.yaml",
    ]

    def compose(*args):
        return subprocess.run(
            [*command, *args],
            env={**os.environ, "EVENT_PRIVATE": str(folder), "KRAFT_CLUSTER_ID": cluster},
            text=True,
            timeout=145,
            check=True,
            stdout=subprocess.PIPE,
        ).stdout.strip()

    config = {
        "bootstrap.servers": "127.0.0.1:19092",
        "security.protocol": "SASL_PLAINTEXT",
        "sasl.mechanism": "PLAIN",
        "sasl.username": "admin",
        "sasl.password": passwords["admin"],
    }
    try:
        for again in (False, True):
            if again:
                compose("stop", "--timeout", "20")
            compose("up", "--wait", "--wait-timeout", "105", "-d")
            port = int(compose("port", "mongo-source", "27017").split(":")[-1])
            check_mongo(port, passwords, again)
            print("MongoDB rs0 verificado", flush=True)
            if topics(config) != cluster:
                raise ValueError("Identificador del broker inesperado")
            if not again:
                producer = Producer(
                    {**config, "enable.idempotence": True, "message.timeout.ms": 12000}
                )
                delivery = []
                producer.produce(
                    TOPIC,
                    key="g0",
                    value="probe",
                    partition=0,
                    on_delivery=lambda error, msg, receipts=delivery: receipts.append(
                        (error, msg.offset())
                    ),
                )
                if producer.flush(18) or delivery != [(None, 0)]:
                    raise ValueError("Falta confirmación del broker")
                del producer
                print("Reinicio con volúmenes", flush=True)
            else:
                consumer = Consumer(
                    {**config, "group.id": "g0_verify", "enable.auto.commit": False}
                )
                try:
                    consumer.assign([TopicPartition(TOPIC, 0, 0)])
                    msg = consumer.poll(18)
                    if (
                        not msg
                        or msg.error()
                        or (msg.key(), msg.value(), msg.offset()) != (b"g0", b"probe", 0)
                    ):
                        raise ValueError("El mensaje no persistió")
                finally:
                    consumer.close()
        evidence.update(
            topics=len(TOPICS),
            mongo_events=4,
            bson_snapshot_records=6,
            bson_delta_records=1,
            pre_post_images=True,
            reader_write_denied=True,
            restart_preserved_data=True,
        )
    except Exception:
        for service in ("mongo-source", "kafka"):
            logs = compose("logs", "--tail", "80", service)
            for line in logs.splitlines():
                if any(
                    word in line.lower()
                    for word in ("error", "denied", "exception", "fatal", "failed", "not found")
                ):
                    for value in [*passwords.values(), files["mongo_key"]]:
                        line = line.replace(value, "***")
                    print(line[:300])
        raise
    finally:
        compose("down", "--volumes", "--timeout", "12")


def main():
    evidence = {"scope": "kraft_mongo_local_clients", "status": "FAIL"}
    try:
        with TemporaryDirectory(dir=ROOT / "artifacts") as tmp:
            run(Path(tmp), evidence)
        evidence["status"] = "PASS"
    finally:
        print("Evidencia", record("events", evidence).relative_to(ROOT))


if __name__ == "__main__":
    main()
