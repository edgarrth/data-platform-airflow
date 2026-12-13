"""Sonda técnica G0 de solapamiento de dos transferencias en el mismo worker."""

import hashlib
from collections.abc import Mapping
from time import monotonic_ns
from typing import BinaryIO, TypedDict

from pe.axiz.data_engineering.ingestion.sftp import fingerprint

# Un único archivo técnico fuera de los directorios que observan P01-P03.
REMOTE_FIXTURE = "/g0/parallel.bin"
BLOCK = b"edep-g0-io-test\n" * 4096
BLOCKS = 128
SIZE = len(BLOCK) * BLOCKS


class ReadSpan(TypedDict):
    """Marcas monotónicas comparables entre procesos del único worker."""

    start_ns: int
    end_ns: int
    bytes_read: int


def fixture_digest() -> bytes:
    """Obtiene la referencia independiente del archivo remoto."""
    digest = hashlib.sha256()
    for _ in range(BLOCKS):
        digest.update(BLOCK)
    return digest.digest()


def check_host_policy(extra: Mapping[str, object]) -> None:
    """Exige clave de servidor fijada antes de hacer una conexión SFTP."""
    key = extra.get("host_key")
    if (
        not isinstance(key, str)
        or not key.strip()
        or str(extra.get("no_host_key_check")).lower() != "false"
        or str(extra.get("allow_host_key_change", False)).lower() != "false"
    ):
        raise ValueError("La conexión de prueba requiere una clave de servidor fija")


def timed_read(stream: BinaryIO) -> ReadSpan:
    """Cronometra sólo la lectura y verificación incremental de bytes."""
    start = monotonic_ns()
    observed = fingerprint(stream, SIZE, SIZE, len(BLOCK))
    end = monotonic_ns()
    if observed != fixture_digest():
        raise ValueError("Contenido incorrecto en el archivo técnico")
    return {"start_ns": start, "end_ns": end, "bytes_read": SIZE}


def overlap_ns(left: ReadSpan, right: ReadSpan) -> int:
    """Falla si el scheduler serializó las transferencias o faltan datos."""
    if any(span["bytes_read"] != SIZE for span in (left, right)):
        raise ValueError("Transferencia incompleta")
    overlap = min(left["end_ns"], right["end_ns"]) - max(left["start_ns"], right["start_ns"])
    if overlap <= 0:
        raise ValueError("No hubo solapamiento entre las dos lecturas")
    return overlap
