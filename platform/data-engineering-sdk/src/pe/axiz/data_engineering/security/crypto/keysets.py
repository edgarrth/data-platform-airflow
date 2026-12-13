"""Lectura de keysets Tink preexistentes en los directorios privados del laboratorio."""

import hashlib
import os
import re
import stat
from collections.abc import Mapping
from pathlib import Path
from typing import Literal, cast

from . import Aead, FieldContext, RawContext, StreamingAead

Purpose = Literal["raw", "field"]


class KeyUnavailable(Exception):
    """El runtime no tiene el material autorizado para esta operación."""


class KeyProvider:
    """La configuración de confianza aporta rutas de montaje y huellas del registro."""

    def __init__(
        self,
        mounts: Mapping[Purpose, Path],
        approved: Mapping[tuple[str, str], bytes],
    ) -> None:
        self._mounts = dict(mounts)
        self._approved = dict(approved)

    def _read(self, purpose: Purpose, version: str) -> str:
        if not re.fullmatch(r"v[0-9]{4}", version) or version == "v0000":
            raise KeyUnavailable("Versión de clave inválida")
        alias = f"settlements_{purpose}"
        expected = self._approved.get((alias, version))
        directory = self._mounts.get(purpose)
        if directory is None or not expected:
            raise KeyUnavailable("Versión de clave no autorizada")
        try:
            folder = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
            try:
                _check_private(folder, 0o700)
                fd = os.open(
                    f"{alias}.{version}.tink.json",
                    os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK,
                    dir_fd=folder,
                )
            finally:
                os.close(folder)
            with os.fdopen(fd, "rb") as stream:
                _check_private(fd, 0o600)
                data = stream.read(65537)
            if len(data) > 65536 or hashlib.sha256(data).digest() != expected:
                raise KeyUnavailable("La huella del keyset no coincide")
            return data.decode()
        except (OSError, UnicodeError):
            raise KeyUnavailable("No se puede abrir la clave requerida") from None

    def _primitive(self, purpose: Purpose, version: str) -> object:
        from tink import (
            TinkError,
            aead,
            json_proto_keyset_format,
            secret_key_access,
            streaming_aead,
        )

        data = self._read(purpose, version)
        module = streaming_aead if purpose == "raw" else aead
        module.register()
        try:
            handle = json_proto_keyset_format.parse(data, secret_key_access.TOKEN)
            return handle.primitive(streaming_aead.StreamingAead if purpose == "raw" else aead.Aead)
        except (TinkError, ValueError):
            raise KeyUnavailable("Keyset incompatible con su propósito") from None

    def verify(self, purpose: Purpose, version: str) -> None:
        """Comprueba también la construcción de la primitiva antes de habilitar el runtime."""
        self._primitive(purpose, version)

    def raw(self, context: RawContext) -> StreamingAead:
        return cast(StreamingAead, self._primitive("raw", context.keyset_version))

    def field(self, context: FieldContext) -> Aead:
        return cast(Aead, self._primitive("field", context.keyset_version))


def _check_private(fd: int, mode: int) -> None:
    info = os.fstat(fd)
    if stat.S_IMODE(info.st_mode) != mode or info.st_uid != os.geteuid():
        raise KeyUnavailable("Propietario o permisos del keyset inválidos")
    if mode == 0o600 and (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1):
        raise KeyUnavailable("Se requiere un archivo regular")
