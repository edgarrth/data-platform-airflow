"""Migraciones SQL transaccionales de las tres bases propias de la plataforma."""

import hashlib
import re
from dataclasses import dataclass
from pathlib import Path

import psycopg

ROOT = Path(__file__).resolve().parent / "migrations"
DATABASES = frozenset({"platform_control", "warehouse", "source"})


class MigrationError(RuntimeError):
    """El historial de la base no es compatible con el despliegue."""


@dataclass(frozen=True)
class Migration:
    number: int
    filename: str
    checksum: str
    sql: str


def inventory(folder: Path) -> list[Migration]:
    versions = []
    for path in sorted(folder.glob("*.sql")):
        match = re.fullmatch(r"V(\d{4})__[a-z][a-z0-9_]*\.sql", path.name)
        if not match or int(match[1]) != len(versions) + 1:
            raise MigrationError("Se requiere una secuencia continua desde V0001")
        data = path.read_bytes()
        if not data.strip():
            raise MigrationError("Migración vacía")
        versions.append(
            Migration(int(match[1]), path.name, hashlib.sha256(data).hexdigest(), data.decode())
        )
    if not versions:
        raise MigrationError("Faltan las migraciones de la base")
    return versions


def migrate(conn: psycopg.Connection, *, root: Path = ROOT) -> list[str]:
    """Aplica sólo el sufijo nuevo, bajo un único lock y transacción por base."""
    database = conn.info.dbname
    if (
        database not in DATABASES
        or conn.info.transaction_status != psycopg.pq.TransactionStatus.IDLE
    ):
        raise MigrationError("Se requiere una conexión dedicada a una base propia")
    versions = inventory(root / database)
    with conn.transaction():
        conn.execute("SET LOCAL lock_timeout = '15s'")
        conn.execute("SELECT pg_advisory_xact_lock(hashtextextended('edep.migrate', 0))")
        conn.execute("CREATE SCHEMA IF NOT EXISTS platform_init")
        conn.execute("REVOKE ALL ON SCHEMA platform_init FROM PUBLIC")
        conn.execute("""
            CREATE TABLE IF NOT EXISTS platform_init.schema_version (
                version integer PRIMARY KEY CHECK (version > 0),
                filename text NOT NULL UNIQUE,
                checksum text NOT NULL CHECK (checksum ~ '^[a-f0-9]{64}$'),
                installed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
                installed_by name NOT NULL DEFAULT current_user
            )
        """)
        history = conn.execute(
            "SELECT version, filename, checksum FROM platform_init.schema_version ORDER BY version"
        ).fetchall()
        if history != [(v.number, v.filename, v.checksum) for v in versions[: len(history)]]:
            raise MigrationError("Historial SQL divergente. Revisar versión, nombre y checksum")
        pending = versions[len(history) :]
        for version in pending:
            conn.execute(version.sql)
            conn.execute(
                "INSERT INTO platform_init.schema_version(version, filename, checksum) VALUES (%s, %s, %s)",
                (version.number, version.filename, version.checksum),
            )
    return [v.filename for v in pending]
