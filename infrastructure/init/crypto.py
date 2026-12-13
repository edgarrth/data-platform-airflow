"""Custodia local de CRY-SFTP-01. Sólo platform-init puede crear nuevas versiones."""

import hashlib
import os
import stat
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from uuid import UUID

import psycopg
import tink
from pe.axiz.data_engineering.security.crypto.keysets import KeyProvider, KeyUnavailable, Purpose
from tink import aead, secret_key_access, streaming_aead

PURPOSES: tuple[Purpose, ...] = ("raw", "field")


@dataclass(frozen=True)
class Registry:
    active: str
    approved: dict[tuple[str, str], bytes]


def directories(root: Path, *, prepare: bool = False) -> dict[Purpose, Path]:
    """En el host root es .secrets/crypto. En el init puede ser /run/secrets/crypto."""
    mounts = {}
    for purpose in PURPOSES:
        path = root / purpose
        if prepare:
            path.mkdir(mode=0o700, exist_ok=True)
        info = path.lstat()
        if (
            not stat.S_ISDIR(info.st_mode)
            or stat.S_IMODE(info.st_mode) != 0o700
            or info.st_uid != os.geteuid()
        ):
            raise KeyUnavailable("Directorio de custodia no autorizado")
        mounts[purpose] = path
    if mounts["raw"].samefile(mounts["field"]):
        raise KeyUnavailable("Los propósitos requieren directorios distintos")
    return mounts


def _create(folder: Path, purpose: Purpose, version: str) -> bytes:
    """No reemplazar archivos. Un remanente tras un fallo bloquea nuevos intentos."""
    streaming_aead.register()
    aead.register()
    template = (
        streaming_aead.streaming_aead_key_templates.AES256_GCM_HKDF_1MB
        if purpose == "raw"
        else aead.aead_key_templates.AES256_GCM
    )
    handle = tink.new_keyset_handle(template)
    data = tink.json_proto_keyset_format.serialize(handle, secret_key_access.TOKEN).encode()
    directory = os.open(folder, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        fd = os.open(
            f"settlements_{purpose}.{version}.tink.json",
            os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
            0o600,
            dir_fd=directory,
        )
        with os.fdopen(fd, "wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(fd)
        os.fsync(directory)
    finally:
        os.close(directory)
    return hashlib.sha256(data).digest()


def _validate(conn, mounts, generation: int) -> Registry:
    rows = conn.execute(
        "SELECT alias, version, sha256, status FROM control.crypto_key_registry"
    ).fetchall()
    approved = {(alias, version): digest for alias, version, digest, _ in rows}
    active = f"v{generation:04d}"
    expected = {
        (f"settlements_{purpose}", f"v{i:04d}")
        for purpose in PURPOSES
        for i in range(1, generation + 1)
    }
    if approved.keys() != expected or any(
        (status == "ACTIVE") != (version == active) for _, version, _, status in rows
    ):
        raise KeyUnavailable("Registro criptográfico incompleto")
    provider = KeyProvider(mounts, approved)
    for purpose, folder in mounts.items():
        versions = {v for alias, v in expected if alias == f"settlements_{purpose}"}
        files = {f"settlements_{purpose}.{v}.tink.json" for v in versions}
        if set(os.listdir(folder)) != files:
            raise KeyUnavailable("Inventario de claves divergente")
        for version in sorted(versions):
            provider.verify(purpose, version)
    return Registry(active, approved)


def _require_empty(control, warehouse, storage_is_empty: Callable[[], bool]) -> None:
    if control.execute("""
        SELECT EXISTS (SELECT FROM control.data_batch)
            OR EXISTS (SELECT FROM control.crypto_operation)
            OR EXISTS (SELECT FROM control.crypto_key_registry)
    """).fetchone()[0]:
        raise KeyUnavailable("El control registra actividad previa")
    if warehouse.execute("SELECT EXISTS (SELECT FROM ops.publication_ledger)").fetchone()[0]:
        raise KeyUnavailable("El warehouse contiene publicaciones")
    if storage_is_empty() is not True:
        raise KeyUnavailable("No se acredita un almacenamiento nuevo")


def provision(
    control: psycopg.Connection,
    warehouse: psycopg.Connection,
    project_id: UUID,
    root: Path,
    *,
    new_storage_check: Callable[[], bool] | None = None,
    rotate_to: str | None = None,
) -> Registry:
    """Valida por defecto. Alta y rotación son explícitas y mutuamente excluyentes.

    El aprovisionador debe comprobar el espacio de objetos del proyecto antes del
    primer arranque. Una rotación repetida a la misma versión es idempotente.
    """
    if control.info.dbname != "platform_control" or warehouse.info.dbname != "warehouse":
        raise ValueError("Bases de inicialización incorrectas")
    if not control.autocommit or not warehouse.autocommit:
        raise ValueError("Se requieren conexiones dedicadas con autocommit")
    if rotate_to is not None and new_storage_check is not None:
        raise ValueError("El alta y la rotación son operaciones separadas")
    mounts = directories(root)
    with control.transaction():
        control.execute("SET LOCAL lock_timeout = '15s'")
        control.execute("SELECT pg_advisory_xact_lock(hashtextextended('edep.crypto', 0))")
        row = control.execute(
            "SELECT project_id, bootstrap_state, generation FROM control.crypto_project FOR UPDATE"
        ).fetchone()
        if row is None:
            if new_storage_check is None:
                raise KeyUnavailable("Proyecto sin registro. Verificar procedencia o restaurar")
            _require_empty(control, warehouse, new_storage_check)
            _validate(control, mounts, 0)
            generation = 1
            control.execute(
                """
                INSERT INTO control.crypto_project(project_id, bootstrap_state, generation)
                VALUES (%s, 'INITIALIZING', 1)
            """,
                (project_id,),
            )
        else:
            if row[:2] != (project_id, "READY"):
                raise KeyUnavailable("Identidad o estado de proyecto incorrecto")
            current = _validate(control, mounts, row[2])
            if rotate_to is None or current.active == rotate_to:
                return current
            generation = row[2] + 1
            if generation > 9999 or rotate_to != f"v{generation:04d}":
                raise KeyUnavailable("Se requiere la siguiente versión de custodia")
            control.execute(
                "UPDATE control.crypto_key_registry SET status='HISTORICAL' WHERE status='ACTIVE'"
            )
        version = f"v{generation:04d}"
        for purpose, folder in mounts.items():
            digest = _create(folder, purpose, version)
            control.execute(
                """
                INSERT INTO control.crypto_key_registry
                    (project_id, alias, version, purpose, sha256, status)
                VALUES (%s, %s, %s, %s, %s, 'ACTIVE')
            """,
                (project_id, f"settlements_{purpose}", version, purpose, digest),
            )
        result = _validate(control, mounts, generation)
        control.execute(
            "UPDATE control.crypto_project SET bootstrap_state='READY', generation=%s WHERE project_id=%s",
            (generation, project_id),
        )
        return result
