"""Ciclo de vida de una instancia efímera del catálogo persistente de G0."""

import json
import os
import secrets
import subprocess
from pathlib import Path

from scripts.evidence import ROOT

COMPOSE = ROOT / "tests/integration/lakehouse/compose.yaml"


def prepare(folder: Path) -> None:
    """Genera material de un solo uso en un directorio privado del controlador."""
    if folder.stat().st_mode & 0o077:
        raise PermissionError("Se requiere directorio privado para el ensayo")
    values = {k: secrets.token_hex(24) for k in ("admin", "jdbc", "secret")}
    values["access"] = "edep" + secrets.token_hex(7)
    values["realm.json"] = json.dumps(
        {"POLARIS": {"client-id": "bootstrap", "client-secret": secrets.token_hex(24)}}
    )
    for name, value in values.items():
        with (folder / name).open("x") as handle:
            handle.write(value)
        (folder / name).chmod(0o444)


def compose(folder: Path, *args: str) -> str:
    """La identidad del proyecto procede del nombre aleatorio del directorio temporal."""
    result = subprocess.run(
        ["docker", "compose", "-p", "edep-lake-" + folder.name.lower(), "-f", str(COMPOSE), *args],
        env={**os.environ, "G0_KEYS": str(folder.resolve())},
        text=True,
        timeout=180,
        check=True,
        stdout=subprocess.PIPE,
    )
    return result.stdout
