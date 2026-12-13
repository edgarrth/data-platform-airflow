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
