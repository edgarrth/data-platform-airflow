"""Comprueba versiones, permisos y persistencia antes de habilitar los DAGs de tablas."""

import json
import os
import subprocess
import sys
import tempfile
from importlib.metadata import version
from pathlib import Path
from time import monotonic

from scripts.evidence import ROOT, record
from scripts.lakehouse.catalog import provision_catalog, provision_storage
from scripts.lakehouse.cluster import COMPOSE, compose, prepare
from scripts.lakehouse.dependencies import EXTENSIONS, JARS, checksum, ensure
from scripts.lakehouse.readers import append_clients, denied, duck_read, py_read


def spark(folder: Path, kind: str, action: str) -> dict:
    """Evita compartir JVM y extensiones incompatibles entre las sesiones."""
    print(f"Spark {kind} / {action}", flush=True)
    start = monotonic()
    env = {
        **os.environ,
        "G0_KEYS": str(folder),
        "SPARK_LOCAL_IP": "127.0.0.1",
        "AWS_EC2_METADATA_DISABLED": "true",
        "PYSPARK_PYTHON": sys.executable,
    }
    subprocess.run(
        [sys.executable, "-m", "scripts.lakehouse.engine", kind, action],
        cwd=ROOT,
        env=env,
        timeout=300,
        check=True,
    )
    result = json.loads((folder / f"{kind}-{action}.json").read_text())
    result["duration_seconds"] = round(monotonic() - start, 3)
    return result


def verify_reads(folder: Path, reference: dict) -> dict:
    py = py_read(folder)
    duck = duck_read(folder)
    for result in (py, duck):
        for key, digest in result.items():
            expected = reference["before_hash" if key == "original" else "hash"]
            if digest != expected:
                raise ValueError(f"Hash lógico divergente en {key}")
    return {"pyiceberg": py, "duckdb": duck, "denied_http": denied(folder)}


def exercise(folder: Path, evidence: dict) -> None:
    """Comprueba los flujos de lectura y escritura contra el mismo catálogo durable."""
    prepare(folder)
    try:
        compose(folder, "up", "-d", "--wait", "--wait-timeout", "120", "polaris")
        evidence["images"] = sorted(compose(folder, "config", "--images").splitlines())
        (folder / "storage.json").write_text(json.dumps(provision_storage(folder)))
        evidence["s3_reader_write"] = "AccessDenied"
        (folder / "clients.json").write_text(json.dumps(provision_catalog(folder)))
        state = spark(folder, "iceberg", "write")
        evidence["iceberg"] = state
        delta = spark(folder, "delta", "write")
        evidence["delta"] = delta
        if any(delta[key] != state[key] for key in ("hash", "before_hash")):
            raise ValueError("Diferencia entre los formatos")
        evidence["before_restart"] = verify_reads(folder, state)
        append_clients(folder)
        print("Reiniciando Polaris y PostgreSQL", flush=True)
        compose(folder, "stop", "polaris")
        compose(folder, "restart", "postgres-platform")
        for service in ("postgres-platform", "polaris"):
            compose(folder, "up", "--no-deps", "-d", "--wait", "--wait-timeout", "90", service)
        restored = spark(folder, "iceberg", "read")
        if restored["snapshot"] != state["current"] or restored["hash"] != state["hash"]:
            raise ValueError("Se perdió el estado de la tabla tras reiniciar")
        evidence["spark_after_restart"] = restored
        evidence["after_restart"] = verify_reads(folder, state)
        if evidence["before_restart"] != evidence["after_restart"]:
            raise ValueError("Lectura inconsistente tras reiniciar")
    finally:
        compose(folder, "down", "--volumes", "--timeout", "8")


def main() -> None:
    evidence = {"scope": "lakehouse_local_spark_rest_s3", "status": "FAIL"}
    try:
        ensure()
        evidence["versions"] = {
            name: version(name) for name in ("pyspark", "duckdb", "pyarrow", "pyiceberg", "boto3")
        }
        evidence["sha256"] = {path.name: checksum(path) for path in (JARS, EXTENSIONS, COMPOSE)}
        with tempfile.TemporaryDirectory(prefix="g0-", dir=ROOT / "artifacts") as directory:
            exercise(Path(directory), evidence)
        evidence["status"] = "PASS"
    finally:
        print("Evidencia", record("lakehouse", evidence).relative_to(ROOT))


if __name__ == "__main__":
    main()
