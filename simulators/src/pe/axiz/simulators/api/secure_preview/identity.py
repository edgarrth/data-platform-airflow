"""Credenciales locales exclusivas del visor de laboratorio."""

import hashlib
import hmac
import json
import os
import re
import secrets
import stat
from collections.abc import Mapping
from pathlib import Path

from .repository import Principal

ROLES = {"preview_reveal", "preview_masked"}
PURPOSE = "RECONCILE"
ITERATIONS = 600_000


def _derive(password: str, salt: bytes) -> bytes:
    return hashlib.pbkdf2_hmac("sha256", password.encode(), salt, ITERATIONS)


def create_verifiers(path: Path, accounts: Mapping[str, tuple[str, str]]) -> None:
    """Alta exclusiva desde platform-init. Las contraseñas se entregan por separado."""
    data = {}
    for username, (role, password) in accounts.items():
        if (
            role not in ROLES
            or not re.fullmatch("[A-Za-z0-9_.-]{1,64}", username)
            or len(password) < 16
        ):
            raise ValueError("Configuración de identidad no válida")
        salt = secrets.token_bytes(16)
        data[username] = {
            "salt": salt.hex(),
            "verifier": _derive(password, salt).hex(),
            "role": role,
        }
    with os.fdopen(os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "w") as out:
        json.dump({"version": 1, "accounts": data}, out)
        out.flush()
        os.fsync(out.fileno())


class Accounts:
    def __init__(self, path: Path):
        with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as handle:
            info = os.fstat(handle.fileno())
            if (
                not stat.S_ISREG(info.st_mode)
                or stat.S_IMODE(info.st_mode) != 0o600
                or info.st_uid != os.geteuid()
            ):
                raise PermissionError("Verificadores sin protección")
            document = json.load(handle)
        if document["version"] != 1:
            raise ValueError("Formato de verificadores desconocido")
        self._records = {}
        for name, entry in document["accounts"].items():
            salt = bytes.fromhex(entry["salt"])
            digest = bytes.fromhex(entry["verifier"])
            if len(salt) != 16 or len(digest) != 32 or entry["role"] not in ROLES:
                raise ValueError("Verificador inválido")
            self._records[name] = salt, digest, entry["role"]

    def authenticate(self, name: str, password: str) -> Principal | None:
        salt, expected, role = self._records.get(name, (bytes(16), bytes(32), None))
        if not hmac.compare_digest(_derive(password, salt), expected) or role is None:
            return None
        return Principal(name, role, frozenset({PURPOSE}))
