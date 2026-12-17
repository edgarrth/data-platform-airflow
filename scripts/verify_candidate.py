"""Extrae y reconstruye el candidato local sin usar los entornos instalados en la raíz."""

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic
from zipfile import ZipFile

from scripts.acceptance import MATRIX
from scripts.candidate import collect, sha
from scripts.evidence import ROOT, record
from scripts.qualification import checksum


def unpack(path, folder):
    digest = checksum(path)
    if path.with_suffix(".zip.sha256").read_text().split() != [digest, path.name]:
        raise ValueError("La huella del ZIP difiere del archivo de control")
    expected = {name: sha(data) for name, data in collect()}
    with ZipFile(path) as bundle:
        if bundle.namelist() != [*expected, "MANIFEST.json"]:
            raise ValueError("Contenido ajeno al árbol fuente")
        metadata = json.loads(bundle.read("MANIFEST.json"))
        if (
            metadata["status"] != "CANDIDATE"
            or metadata["sha256"] != expected
            or metadata.get("acceptance_matrix_sha256")
            != expected[MATRIX.relative_to(ROOT).as_posix()]
        ):
            raise ValueError("Manifiesto divergente")
        bundle.extractall(folder)
    for name, value in expected.items():
        if checksum(folder / name) != value:
            raise ValueError("Hash divergente en " + name)
    return digest


def verify(folder, *, host_preflight=True):
    env = {
        k: v
        for k, v in os.environ.items()
        if k
        not in {
            "PYTHONPATH",
            "VIRTUAL_ENV",
            "PYTHONHOME",
            "MAKEFLAGS",
            "MAKELEVEL",
            "MAKEOVERRIDES",
            "PYTHON",
            "PLATFORM_PYTHON",
            "COMPOSE_FILE",
            "COMPOSE_PROJECT_NAME",
            "COMPOSE_PROFILES",
        }
    }
    env["PYTHONNOUSERSITE"] = "1"

    def run(*args):
        subprocess.run(args, env=env, cwd=folder, check=True)

    run(sys.executable, "-m", "venv", ".venv")
    run(
        "uv",
        "pip",
        "install",
        "--python",
        ".venv/bin/python",
        "--require-hashes",
        "--only-binary=:all:",
        "-r",
        "locks/requirements-dev.lock",
    )
    run("make", "install-dev", "check", "smoke-analytics", "wheel")
    run(
        ".venv/bin/python",
        "-X",
        "pycache_prefix=" + str(folder / "artifacts" / "bytecode"),
        "-m",
        "compileall",
        "-q",
        "scripts",
        "infrastructure/init",
        "pipelines/src",
        "pipelines/dags",
        "pipelines/jobs",
        "simulators/src",
        "semantic/src",
        "platform/data-engineering-sdk/src",
        "tests",
    )
    # Reutiliza sólo descargas verificadas por prepare-platform, nunca un entorno instalado.
    cache = []
    for item in ("jars", "duckdb", "connect"):
        source = ROOT / "artifacts" / item
        if source.is_dir():
            shutil.copytree(source, folder / "artifacts" / item)
            cache.append(item)
    run("make", "build-base", "preflight", "MODE=compose")
    sums = Path("artifacts/wheels/SHA256SUMS")
    if host_preflight:
        run("make", "preflight", "MODE=host")
    for wheel in (folder / sums.parent).glob("*.whl"):
        with ZipFile(wheel) as archive:
            if any(name.endswith(".pyc") for name in archive.namelist()):
                raise ValueError("Bytecode local incluido en " + wheel.name)
    if (folder / sums).read_bytes() != (ROOT / sums).read_bytes():
        raise ValueError("Las wheels difieren de las de la raíz")
    reports = ROOT / "artifacts/reports/candidate"
    reports.mkdir(parents=True, exist_ok=True)
    for mode in ("local", "analytics"):
        shutil.copyfile(
            folder / f"artifacts/reports/{mode}.xml",
            reports / f"{mode}.xml",
        )
    return dict(cache=cache, wheels=(folder / sums).read_text().splitlines())


def main():
    path = ROOT / "artifacts/release/edep-airflow-poc-0.1.0-candidate.zip"
    start = monotonic()
    with TemporaryDirectory(prefix="edep-check-") as work:
        folder = Path(work)
        digest = unpack(path, folder)
        details = verify(folder)
    result = dict(
        candidate=digest, status="PASS", elapsed_seconds=round(monotonic() - start, 2), **details
    )
    print(record("candidate-build", result).relative_to(ROOT), digest)


if __name__ == "__main__":
    main()
