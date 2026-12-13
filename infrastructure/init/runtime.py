"""Clientes de los procesos de inicialización y de streaming."""

import os
from pathlib import Path

import psycopg
from pymongo import MongoClient

from infrastructure.init.events import DB

PRIVATE = Path(os.getenv("PRIVATE", "/run/secrets"))


def secret(name):
    return (PRIVATE / name).read_text().strip()


def pg(database, user, credential=None):
    return psycopg.connect(
        host="postgres-source" if database == "source" else "postgres-platform",
        dbname=database,
        user=user,
        password=secret(credential or user),
        connect_timeout=10,
        autocommit=True,
    )


def stream_transaction(operation):
    """Reabre sólo operaciones idempotentes por offset o ventana. Conserva la generación."""
    import time

    for delay in (1, 2, 4, None):
        try:
            with pg("platform_control", "stream_writer") as db:
                return operation(db)
        except psycopg.OperationalError as exc:
            code = exc.sqlstate or ""
            transient = (
                isinstance(exc, psycopg.errors.ConnectionTimeout)
                or code.startswith("08")
                or code in {"40001", "40P01", "55P03", "57P01", "57P02", "57P03"}
            )
            if not code and any(
                text in str(exc).lower()
                for text in (
                    "connection refused",
                    "timeout expired",
                    "connection is closed",
                    "server closed the connection",
                    "connection reset by peer",
                    "consuming input failed",
                )
            ):
                transient = True
            if delay is None or not transient:
                raise
            print("Reconexión de streaming en", delay, "s", flush=True)
            time.sleep(delay)


def flush_pending(producer):
    """Espera la entrega original sin volver a publicar al expirar el primer sondeo."""
    return any(producer.flush(10) == 0 for _ in range(3))


def kafka(name):
    return {
        "bootstrap.servers": os.getenv("EDEP_KAFKA", "kafka:9092"),
        "security.protocol": "SASL_PLAINTEXT",
        "sasl.mechanism": "PLAIN",
        "sasl.username": name,
        "sasl.password": secret("kafka_" + name),
    }


def mongo(role):
    admin = role == "admin"
    return MongoClient(
        "mongo-source",
        27017,
        username="edep_admin" if admin else "source_" + role,
        password=secret("mongo_" + role),
        authSource="admin" if admin else DB,
        directConnection=True,
        serverSelectionTimeoutMS=30000,
        socketTimeoutMS=20000,
    )
