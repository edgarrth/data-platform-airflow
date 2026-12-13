"""Preparación separada del ensayo. Cada descarga se valida antes de publicarse."""

import argparse
import gzip
import hashlib
import re
import shutil
import tempfile
from pathlib import Path
from urllib.request import urlopen

from scripts.evidence import ROOT

JARS = ROOT / "infrastructure/jars.lock"
EXTENSIONS = ROOT / "infrastructure/duckdb-extensions.lock"


def checksum(path: Path) -> str:
    """Calcula SHA-256 sin materializar el contenido en memoria."""
    with path.open("rb") as handle:
        return hashlib.file_digest(handle, "sha256").hexdigest()


def fetch(path: Path, sha: str, url: str) -> None:
    """Sólo instala binarios de los dos orígenes oficiales del laboratorio."""
    if not url.startswith(
        ("https://repo.maven.apache.org/maven2/", "https://extensions.duckdb.org/")
    ):
        raise ValueError("Origen no admitido")
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=path.parent) as temp:
        staged = Path(temp) / path.name
        with urlopen(url, timeout=120) as response, staged.open("xb") as output:
            if url.endswith(".gz") and not url.endswith(".tar.gz"):
                with gzip.GzipFile(fileobj=response) as source:
                    shutil.copyfileobj(source, output)
            else:
                shutil.copyfileobj(response, output)
        if checksum(staged) != sha:
            raise ValueError(f"SHA-256 inesperado para {path.name}")
        staged.replace(path)


def install_extension(path: Path, sha: str) -> None:
    """El instalador oficial resuelve el repositorio apropiado del runtime fijado."""
    import duckdb

    relative = path.relative_to(ROOT / "artifacts/duckdb")
    if (
        len(relative.parts) != 3
        or relative.parts[0] != "v" + duckdb.__version__
        or relative.parts[1] != "linux_amd64"
        or not re.fullmatch(r"[a-z0-9_]+[.]duckdb_extension", path.name)
    ):
        raise ValueError("Extensión incompatible con el lock de DuckDB")
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=path.parent) as tmp:
        with duckdb.connect(
            ":memory:", config={"extension_directory": tmp, "allow_unsigned_extensions": False}
        ) as con:
            con.install_extension(path.stem)
        staged = Path(tmp) / relative
        if not staged.is_file() or checksum(staged) != sha:
            raise ValueError("SHA-256 inesperado para " + path.name)
        staged.replace(path)


def ensure(*, download: bool = False) -> None:
    """En ejecución, fallar sin red si cambió algún artefacto."""
    entries = []
    for line in JARS.read_text().splitlines():
        _, name, sha, url = line.split()
        entries.append((ROOT / "artifacts/jars" / name, sha, url))
    for line in EXTENSIONS.read_text().splitlines():
        sha, name = line.split()
        entries.append(
            (ROOT / "artifacts/duckdb" / name, sha, f"https://extensions.duckdb.org/{name}.gz")
        )
    for path, sha, url in entries:
        if not path.resolve().is_relative_to(ROOT / "artifacts"):
            raise ValueError("Ruta de dependencia fuera de artifacts")
        if not path.exists() and download:
            if path.is_relative_to(ROOT / "artifacts/duckdb"):
                install_extension(path, sha)
            else:
                fetch(path, sha, url)
        if not path.is_file() or checksum(path) != sha:
            raise ValueError(f"Dependencia ausente o alterada: {path.name}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--download", action="store_true")
    ensure(download=parser.parse_args().download)
