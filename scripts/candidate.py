"""Paquete fuente reproducible. No concede aprobación de release."""

import hashlib
import json
import re
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo

from scripts.evidence import ROOT

FOLDERS = (
    "environments",
    "infrastructure",
    "locks",
    "ml",
    "pipelines",
    "platform",
    "scripts",
    "semantic",
    "simulators",
    "tests",
    ".validation/implementacion-v2.13",
)
FILES = (
    "Makefile",
    "README.md",
    "requirements-dev.txt",
    "pyproject.toml",
    ".gitignore",
    ".env.example",
)
DESIGN = ".validation/definitions/diseno-tecnicov2.13.md"
GENERATED = {"infrastructure/requests/airflow/settlements-ingestion.json"}
SKIP = {"__pycache__", "build", "dist", ".pytest_cache", ".ruff_cache", ".mypy_cache"}
MAIL = re.compile(rb"[a-zA-Z0-9._%+-]+@(?:gmail|hotmail|outlook)\.com", re.I)
PRIVATE = re.compile(
    rb"-----BEGIN [^-]*PRIVATE KEY-----|/home/(?!airflow/)[a-zA-Z0-9_.-]+/|(?:AKIA|ASIA)[A-Z0-9]{16}"
)


def collect():
    paths = [ROOT / f for f in (*FILES, DESIGN)]
    for folder in FOLDERS:
        paths.extend(f for f in (ROOT / folder).rglob("*") if f.is_file())
    for p in sorted(paths):
        local = p.relative_to(ROOT)
        if local.as_posix() in GENERATED:
            continue
        if any(part in SKIP or part.endswith(".egg-info") for part in local.parts):
            continue
        if (
            p.is_symlink()
            or not p.resolve().is_relative_to(ROOT.resolve())
            or p.name == ".env"
            or ".secrets" in local.parts
            or p.suffix in {".pyc", ".pem", ".key", ".p12", ".jar", ".whl", ".log", ".zip"}
        ):
            raise ValueError(f"Ruta prohibida en el paquete {local}")
        data = p.read_bytes()
        if local.as_posix() == DESIGN:
            data = MAIL.sub(b"operaciones@lab.invalid", data)
        if PRIVATE.search(data) or MAIL.search(data):
            raise ValueError(f"Revisar contenido privado de {local}")
        yield local.as_posix(), data


def sha(content):
    return hashlib.sha256(content).hexdigest()


def review_archive(path, secrets):
    with ZipFile(path) as archive:
        found = any(
            s in data
            for name in archive.namelist()
            for data in [archive.read(name)]
            for s in secrets
        )
    if found:
        raise ValueError("Credencial local encontrada en el candidato")
    return dict(checked=len(secrets), found=found, candidate=sha(path.read_bytes()))


def build(path):
    content = dict(collect())
    metadata = {
        "status": "CANDIDATE",
        "design": "2.13",
        "original_design_sha256": sha((ROOT / DESIGN).read_bytes()),
        "notice": "El documento de diseño distribuido sustituye el correo personal por una dirección de laboratorio. G6 pendiente.",
        "sha256": {name: sha(data) for name, data in content.items()},
    }
    content["MANIFEST.json"] = json.dumps(
        metadata, sort_keys=True, indent=2, ensure_ascii=False
    ).encode()
    with ZipFile(path, "w", compression=ZIP_DEFLATED) as bundle:
        for name, data in content.items():
            info = ZipInfo(name)
            info.create_system = 3
            info.external_attr = (0o100755 if name.endswith(".sh") else 0o100644) << 16
            bundle.writestr(info, data, compress_type=ZIP_DEFLATED, compresslevel=9)
    with ZipFile(path) as bundle, TemporaryDirectory() as tmp:
        if bundle.testzip() or bundle.namelist() != list(content):
            raise ValueError("Índice del paquete divergente")
        bundle.extractall(tmp)
        for name, expected in content.items():
            if (Path(tmp) / name).read_bytes() != expected:
                raise ValueError("Extracción divergente en " + name)
    return sha(path.read_bytes())


def main():
    dest = ROOT / "artifacts/release"
    dest.mkdir(parents=True, exist_ok=True)
    path = dest / "edep-airflow-poc-0.1.0-candidate.zip"
    source = ROOT / ".secrets/platform/source/metrics"
    secrets = [source.read_bytes().strip()] if source.is_file() else []
    if any(len(s) < 32 for s in secrets):
        raise ValueError("Credencial de Grafana inválida")
    with TemporaryDirectory(dir=dest) as tmp:
        staged = Path(tmp) / path.name
        digest = build(staged)
        audit = review_archive(staged, secrets)
        if build(staged) != digest:
            raise ValueError("Paquete no reproducible")
        staged.replace(path)
    path.with_suffix(".zip.audit.json").write_text(json.dumps(audit))
    path.with_suffix(".zip.sha256").write_text(f"{digest}  {path.name}\n")
    print(path.relative_to(ROOT), digest)


if __name__ == "__main__":
    main()
