"""Protección de liquidaciones CRY-SFTP-01 con primitivas de Tink del runtime autorizado."""

import json
import re
from collections.abc import Callable
from dataclasses import asdict, dataclass
from typing import BinaryIO, Protocol

from pe.axiz.data_engineering.streams import fingerprint

_CHUNK = 64 * 1024


class StreamingAead(Protocol):
    def new_encrypting_stream(self, target: BinaryIO, aad: bytes, /) -> BinaryIO: ...

    def new_decrypting_stream(self, source: BinaryIO, aad: bytes, /) -> BinaryIO: ...


class Aead(Protocol):
    def encrypt(self, plaintext: bytes, associated_data: bytes, /) -> bytes: ...

    def decrypt(self, ciphertext: bytes, associated_data: bytes, /) -> bytes: ...


@dataclass(frozen=True, kw_only=True)
class _Context:
    profile_version: str
    contract_version: str
    keyset_version: str

    def __post_init__(self) -> None:
        if any(not isinstance(v, str) or not v.strip() for v in asdict(self).values()):
            raise ValueError("Contexto criptográfico incompleto")
        if not re.fullmatch(r"v[0-9]{4}", self.keyset_version) or self.keyset_version == "v0000":
            raise ValueError("Versión de custodia inválida")

    def _canonical(self, **values: str) -> bytes:
        data = {**asdict(self), "dataset": "settlements", **values}
        return json.dumps(data, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()


@dataclass(frozen=True, kw_only=True)
class RawContext(_Context):
    source_id: str
    capture_id: str

    def aad(self) -> bytes:
        return self._canonical(purpose="bronze_raw")


@dataclass(frozen=True, kw_only=True)
class FieldContext(_Context):
    record_id: str
    record_version: str

    def aad(self) -> bytes:
        return self._canonical(
            purpose="settlement_private_reference", field="beneficiary_account_ref"
        )


@dataclass(frozen=True)
class Original:
    """Control restringido del origen. La huella del objeto se mide por separado."""

    size: int
    sha256: bytes

    def __post_init__(self) -> None:
        if self.size < 0 or len(self.sha256) != 32:
            raise ValueError("Control del original inválido")


def encrypt_raw_stream(
    source: BinaryIO,
    pending: BinaryIO,
    context: RawContext,
    primitive: StreamingAead,
    *,
    expected_size: int,
    max_bytes: int,
) -> Original:
    """P01 mantiene abierto el origen. Tink cierra el destino cifrado de este intento."""
    if not 0 <= expected_size <= max_bytes:
        raise ValueError("Presupuesto de captura inválido")
    with primitive.new_encrypting_stream(pending, context.aad()) as encrypted:

        def write(block: bytes) -> None:
            if encrypted.write(block) != len(block):
                raise OSError("Escritura cifrada incompleta")

        digest = fingerprint(source, expected_size, max_bytes, _CHUNK, consume=write)
    return Original(expected_size, digest)


def open_verified_raw(
    ciphertext: BinaryIO,
    context: RawContext,
    primitive: StreamingAead,
    *,
    original: Original,
    stage_private: Callable[[bytes], None],
) -> None:
    """P11 sólo puede publicar después de este retorno y de los controles de negocio.

    El callback procesa fragmentos en memoria y protege el campo antes de persistir.
    Si la operación falla, el llamador debe descartar todo el candidato privado.
    """
    with primitive.new_decrypting_stream(ciphertext, context.aad()) as decrypted:
        actual = fingerprint(decrypted, original.size, original.size, _CHUNK, consume=stage_private)
    if actual != original.sha256:
        raise ValueError("La huella del original difiere del registro de captura")


def encrypt_sensitive_field(value: str, context: FieldContext, primitive: Aead) -> bytes:
    """Cifra el valor lógico ya validado, sin normalizarlo."""
    return primitive.encrypt(value.encode(), context.aad())


def decrypt_sensitive_field(ciphertext: bytes, context: FieldContext, primitive: Aead) -> str:
    """El visor debe autorizar y auditar la solicitud antes de invocar esta operación."""
    return primitive.decrypt(ciphertext, context.aad()).decode()
