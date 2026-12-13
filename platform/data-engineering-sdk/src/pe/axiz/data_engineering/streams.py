"""Transferencia binaria con límite y comprobación de EOF."""

import hashlib
from collections.abc import Callable
from typing import BinaryIO


def fingerprint(
    stream: BinaryIO,
    expected_size: int,
    max_bytes: int,
    chunk_bytes: int,
    *,
    consume: Callable[[bytes], None] | None = None,
) -> bytes:
    """Calcula SHA-256 en memoria acotada y detecta truncamiento o crecimiento."""
    if not 0 <= expected_size <= max_bytes or chunk_bytes <= 0:
        raise ValueError("Presupuesto de lectura inválido")
    digest = hashlib.sha256()
    remaining = expected_size
    while remaining:
        block = stream.read(min(chunk_bytes, remaining))
        if not block:
            raise EOFError("Transferencia incompleta")
        remaining -= len(block)
        digest.update(block)
        if consume is not None:
            consume(block)
    if stream.read(1) != b"":
        raise ValueError("El archivo creció durante la lectura")
    return digest.digest()
