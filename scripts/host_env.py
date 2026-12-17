"""Entornos de aplicaciones para Fedora WSL con Conda y locks SHA-256."""

import hashlib
import json
import os
import re
import shutil
import subprocess
from pathlib import Path

import yaml

from scripts.evidence import ROOT, record

BASE = ROOT / "artifacts/conda"
EXPLICIT = ROOT / "locks/conda-linux-64.lock"
IMPORTS = {
    "python": "fastapi psycopg pymongo confluent_kafka tink openpyxl pe.axiz.simulators",
    "metadata": "requests psycopg httpx",
    "airflow": "airflow airflow.providers.apache.kafka airflow.providers.fab celery tink pglast",
    "analytics": "duckdb pyiceberg pyarrow sklearn skops shap",
    "spark": (
        "pyspark pyspark.sql psycopg pyarrow openpyxl defusedxml tink "
        "pe.axiz.pipelines.jobs.spark.settlement_inputs pe.axiz.pipelines.jobs.spark.projection"
    ),
    "flink": "pyflink pyflink.datastream",
}


def requirements(name):
    config = yaml.safe_load((ROOT / "environments" / f"{name}.yml").read_text())
    python, pip, groups = config["dependencies"]
    if (config["name"], config["channels"], python, pip) != (
        "edep-" + name,
        ["conda-forge", "nodefaults"],
        "python=3.12.16",
        "pip=26.3.1",
    ):
        raise ValueError("El entorno difiere del lock Conda")
    args = []
    for line in groups["pip"]:
        if not re.fullmatch(r"-r locks/requirements-[a-z]+\.lock", line):
            raise ValueError("Ruta de lock inesperada")
        args.extend(line.split())
    return args


def verify_conda(prefix):
    expected = EXPLICIT.read_text().splitlines()[1:]
    records = [json.loads(p.read_bytes()) for p in (prefix / "conda-meta").glob("*.json")]
    actual = sorted(row["url"] + "#" + row["sha256"] for row in records)
    if sorted(expected) != actual:
        raise ValueError(f"Paquetes Conda distintos al lock en {prefix.name}")
    return len(actual)


def java_home():
    home = os.environ.get("JAVA_HOME")
    if home:
        return Path(home).resolve(strict=True)
    executable = shutil.which("java")
    if not executable:
        raise ValueError("Definir JAVA_HOME con el JDK 17 de Spark")
    return Path(executable).resolve(strict=True).parent.parent


def java_version():
    output = subprocess.check_output(
        [java_home() / "bin/java", "-version"], stderr=subprocess.STDOUT, text=True, timeout=15
    )
    if not re.search(r'version "17\.', output):
        raise ValueError("Definir JAVA_HOME con el JDK 17 de Spark")
    return output.splitlines()[0]


def install(name):
    prefix = BASE / "envs" / ("edep-" + name)
    args = requirements(name)
    if not prefix.exists():
        subprocess.run(
            ["conda", "create", "--yes", "--quiet", "--prefix", prefix, "--file", EXPLICIT],
            env={**os.environ, "HOME": str(BASE)},
            check=True,
        )
    count = verify_conda(prefix)
    python = prefix / "bin/python"
    subprocess.run(
        ["uv", "pip", "install", "--python", python, "--require-hashes", *args], check=True
    )
    wheels = ROOT / "artifacts/wheels"
    packages = ["data_engineering"]
    if name != "flink":
        packages.extend(["pipelines", "simulators"])
    paths = [wheels / f"axiz_{key}-0.1.0-py3-none-any.whl" for key in packages]
    subprocess.run(
        [
            "uv",
            "pip",
            "install",
            "--offline",
            "--no-deps",
            "--reinstall",
            "--python",
            python,
            *paths,
        ],
        check=True,
    )
    subprocess.run([python, "-I", "-m", "pip", "check"], check=True)
    imports = "pe.axiz.data_engineering " + IMPORTS[name]
    subprocess.run([python, "-I", "-c", "import " + ", ".join(imports.split())], check=True)
    return dict(
        conda=count,
        imports=imports.split(),
        wheels={path.name: hashlib.sha256(path.read_bytes()).hexdigest() for path in paths},
    )


def main():
    java = java_version()
    os.environ.update(
        CONDA_PKGS_DIRS=str(BASE / "pkgs"),
        CONDA_ENVS_PATH=str(BASE / "envs"),
        CONDA_REGISTER_ENVS="false",
        CONDA_NOTIFY_OUTDATED_CONDA="false",
        AIRFLOW_HOME=str(BASE / "airflow"),
        OPENBLAS_NUM_THREADS="1",
        OMP_NUM_THREADS="1",
    )
    environments = {}
    for name in IMPORTS:
        print("Verificando", name, flush=True)
        environments[name] = install(name)
    print(
        record(
            "host-environments", dict(status="PASS", java=java, environments=environments)
        ).relative_to(ROOT)
    )


if __name__ == "__main__":
    main()
