"""Carga repetible de fuentes. El recibo Kafka y los eventos comparten transacción."""

import base64
import hashlib
import os
import time
from datetime import date, datetime
from pathlib import Path

import paramiko
from bson import Decimal128
from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition
from pe.axiz.simulators.generator.baseline import Baseline, encode
from pe.axiz.simulators.generator.history import merchant_category
from pe.axiz.simulators.generator.references import seed_file
from pe.axiz.simulators.generator.settlement_inputs import supplements
from psycopg.types.json import Jsonb
from pymongo import UpdateOne

from infrastructure.init import outbox
from infrastructure.init.runtime import DB, PRIVATE, kafka, mongo, pg, secret


def relational(model):
    counts = model.counts
    effective = model.start.isoformat() + "T00:00:00-05:00"
    with pg("source", "source_seed") as db, db.transaction(), db.cursor() as cur:
        cur.executemany(
            "INSERT INTO payments.customers(customer_id,segment,country,effective_at,monthly_income) VALUES (%s,%s,'PE',%s,%s) ON CONFLICT DO NOTHING",
            (
                (
                    f"CUST-{i:06}",
                    ("retail", "business", "premium")[i % 3],
                    effective,
                    900 + (i * 139 + model.seed) % 18500,
                )
                for i in range(1, counts["customers"] + 1)
            ),
        )
        cur.executemany(
            "INSERT INTO payments.cards(card_id,customer_id,product,status,effective_at) VALUES (%s,%s,'debit','ACTIVE',%s) ON CONFLICT DO NOTHING",
            ((f"tok_{i:06}", f"CUST-{i:06}", effective) for i in range(1, counts["cards"] + 1)),
        )
        cur.executemany(
            "INSERT INTO payments.merchants(merchant_id,name_synthetic,mcc,status,effective_at) VALUES (%s,%s,%s,'ACTIVE',%s) ON CONFLICT DO NOTHING",
            (
                (f"MER-{i:05}", f"Comercio {i}", merchant_category(i), effective)
                for i in range(1, counts["merchants"] + 1)
            ),
        )
        cur.executemany(
            "INSERT INTO payments.terminals(terminal_id,merchant_id,location_code,effective_at) VALUES (%s,%s,%s,%s) ON CONFLICT DO NOTHING",
            (
                (f"TERM-{i:06}", f"MER-{(i + 1) // 2:05}", f"LOC-{i % 25}", effective)
                for i in range(1, counts["terminals"] + 1)
            ),
        )
        cur.execute(
            "CREATE TEMP TABLE batch AS SELECT authorization_id,card_id,merchant_id,amount,currency,status,occurred_at,NULL::jsonb payload FROM payments.authorizations WITH NO DATA"
        )
        with cur.copy("COPY batch FROM STDIN") as writer:
            for auth, _ in model.events():
                writer.write_row(
                    [
                        auth[k]
                        for k in (
                            "authorization_id",
                            "card_id",
                            "merchant_id",
                            "amount",
                            "currency",
                            "status",
                            "occurred_at",
                        )
                    ]
                    + [Jsonb(outbox.event(auth, auth["authorization_id"]))]
                )
        outbox.stage(cur, model.identity)


def documents(model):
    changes = []
    for _, item in model.events():
        if item and item["status"] == "CAPTURED":
            number = len(changes) + 1
            event = dict(
                transaction_id=item["transaction_id"],
                amount=Decimal128(item["amount"]),
                currency=item["currency"],
                source_version=1,
                status=["OPEN", "WON", "LOST"][number % 3],
                updated_at=datetime.fromisoformat(item["occurred_at"]),
                details={"reason": "DUPLICATE", "evidence": None},
            )
            changes.append(
                UpdateOne({"_id": f"DIS-{number:06}"}, {"$setOnInsert": event}, upsert=True)
            )
            if number == model.counts["disputes"]:
                break
    with mongo("seed") as client:
        client[DB].disputes.bulk_write(changes)
        client[DB].investigations.update_one(
            {"_id": "INV-000001"},
            {
                "$setOnInsert": dict(
                    dispute_id="DIS-000001",
                    updated_at=event["updated_at"],
                    status="OPEN",
                    source_version=1,
                )
            },
            upsert=True,
        )


def files(model, *, extra=False):
    hashes = {}
    host_key = paramiko.Ed25519Key(data=base64.b64decode(secret("host_public").split()[1]))
    with paramiko.SSHClient() as client:
        client.get_host_keys().add("[sftp]:2222", host_key.get_name(), host_key)
        client.connect(
            "sftp",
            port=2222,
            username="depositor",
            key_filename=str(PRIVATE / "depositor_key"),
            allow_agent=False,
            look_for_keys=False,
            timeout=10,
            auth_timeout=10,
        )
        with client.open_sftp() as sftp:
            sftp.get_channel().settimeout(15)
            existing = set(sftp.listdir("."))
            for name, body in supplements(model) if extra else model.files():
                if name not in existing:
                    with sftp.open(name + ".part", "wb") as output:
                        output.write(body)
                    sftp.rename(name + ".part", name)
                with sftp.open(name, "rb") as saved:
                    if saved.read() != body:
                        raise ValueError("El depósito remoto no corresponde al seed")
                hashes[name] = hashlib.sha256(body).hexdigest()
    return hashes


RECEIPTS = "edep.seed.receipts"


def already_sent(seed_id):
    consumer = Consumer(
        {
            **kafka("seed"),
            "group.id": "seed-verify",
            "enable.auto.commit": False,
            "enable.partition.eof": True,
            "isolation.level": "read_committed",
        }
    )
    try:
        consumer.assign([TopicPartition(RECEIPTS, 0, 0)])
        deadline = time.monotonic() + 40
        while time.monotonic() < deadline:
            msg = consumer.poll(1)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    return False
                raise KafkaException(msg.error())
            if msg.key() == seed_id.encode():
                return True
        raise TimeoutError("Lectura incompleta del tópico de recibos")
    finally:
        consumer.close()


def publish(model):
    producer = Producer(
        {
            **kafka("seed"),
            "transactional.id": "edep-seed",
            "transaction.timeout.ms": 150000,
            "compression.type": "zstd",
        }
    )
    producer.init_transactions(35)
    with pg("source", "source_seed") as db:
        outbox.deliver(
            db,
            model.identity,
            model.counts["authorizations"],
            already_sent,
            lambda rows: send_batch(producer, model, rows),
        )


def send_batch(producer, model, rows):
    producer.begin_transaction()
    failed = []

    def result(err, _msg):
        if err:
            failed.append(err.code())

    try:
        for (identity, record), (auth, payment) in zip(rows, model.events(), strict=True):
            if (
                record != outbox.event(auth, auth["authorization_id"])
                or identity != auth["authorization_id"]
            ):
                raise ValueError("Evento distinto de la versión reclamada")
            items = [("authorizations", identity, record)]
            if payment:
                key = payment["transaction_id"]
                items.append(("payments", key, outbox.event(payment, key)))
            for topic, identity, item in items:
                body = encode(item)
                while True:
                    try:
                        producer.produce(
                            topic + ".events.v1", key=identity, value=body, on_delivery=result
                        )
                        break
                    except BufferError:
                        producer.poll(0.2)
                producer.poll(0)
        producer.produce(
            RECEIPTS, key=model.identity, value=encode(model.counts), on_delivery=result
        )
        if producer.flush(60) or failed:
            raise RuntimeError("Entregas Kafka sin confirmar")
        producer.commit_transaction(35)
    except Exception:
        producer.abort_transaction(35)
        raise


def main():
    from infrastructure.init.history import seed as history

    model = Baseline(
        int(os.getenv("SEED", "42")),
        os.getenv("DATA_SCALE", "tiny"),
        date.fromisoformat(os.getenv("BUSINESS_START_DATE", "2026-01-01")),
        int(os.getenv("BUSINESS_DAYS", "30")),
        os.getenv("SCENARIO", "baseline"),
    )
    with pg("platform_control", "publisher") as control:
        control.execute("SELECT pg_advisory_lock(hashtextextended('edep.seed',0))")
        previous = control.execute("SELECT seed_id FROM control.seed_manifest").fetchall()
        if previous and previous != [(model.identity,)]:
            raise ValueError("El proyecto pertenece a otro seed")
        rest = seed_file(
            Path("/opt/source/seed.json"),
            model.start,
            seed=model.seed,
            customers=model.counts["customers"],
            days=model.days,
        )
        supplemental = files(model, extra=True)
        print("Comisiones y ajustes verificados", len(supplemental))
        if previous:
            if not already_sent(model.identity):
                raise ValueError("Falta recibo del seed en Kafka")
            history(model)
            print("seed_ready reutilizado", model.identity)
            return
        relational(model)
        print("PostgreSQL confirmado")
        documents(model)
        history(model)
        print("MongoDB confirmado")
        hashes = files(model)
        hashes.update(supplemental)
        print("SFTP y REST confirmados")
        publish(model)
        oracle = {**model.oracle(), "sftp": hashes, "rest": rest}
        control.execute(
            "INSERT INTO control.seed_manifest(seed_id,version,digest,counts,oracle) VALUES (%s,%s,%s,%s,%s)",
            (
                model.identity,
                model.version,
                hashlib.sha256(encode(oracle)).hexdigest(),
                Jsonb(model.counts),
                Jsonb(oracle),
            ),
        )
        print("seed_ready", model.identity, model.counts)


if __name__ == "__main__":
    main()
