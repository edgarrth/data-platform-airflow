"""Cada imagen externa usada en un build o ensayo debe coincidir con el inventario."""

import re
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
LOCAL = {
    "edep-airflow",  # Contexto de build service:airflow-init
    "edep-flink:2.3.1",
    "edep-airflow-base:3.4.1",
    "edep-airflow:3.4.1",
    "edep-platform:0.1.0",
    "edep-connect:4.4.0",
    "edep-stream:4.1.4",
    "edep-worker:3.4.1",
    "edep-g0-worker:3.4.1",
    "edep-source-api:0.1.0",
    "edep-spark-base:4.1.4",
    "edep-g0-airflow:3.4.1",
    "edep-rest-airflow:3.4.1",
}


def test_integrations_pin_external_images():
    lock = yaml.safe_load((ROOT / "infrastructure/images.lock.yaml").read_text())
    used = set()
    for directory in ("infrastructure", "tests/integration"):
        for path in (ROOT / directory).rglob("*"):
            if path.name == "Dockerfile":
                pattern = r"^FROM\s+(\S+)"
            elif path.suffix in (".yaml", ".yml"):
                pattern = r"^ *image:\s+(\S+)"
            else:
                continue
            for image in re.findall(pattern, path.read_text(), re.MULTILINE):
                if image in LOCAL:
                    continue
                name, _, digest = image.strip("\"'").partition("@")
                assert re.fullmatch("sha256:[0-9a-f]{64}", digest), path
                assert lock["external"][name] == digest, path
                used.add(name)
    assert used == lock["external"].keys()


def test_tags_match_locked_versions():
    lock = yaml.safe_load((ROOT / "infrastructure/images.lock.yaml").read_text())
    tags = dict(
        line.split("=", 1)
        for line in (ROOT / "infrastructure/versions.lock.env").read_text().splitlines()
        if line and not line.startswith("#")
    )
    for name in lock["external"]:
        repository, tag = name.rsplit(":", 1)
        service = repository.rsplit("/", 1)[1] if "/" in repository else repository
        if repository == "docker.getcollate.io/openmetadata/server":
            service = "openmetadata"
        assert tags[service.upper().replace("-", "_") + "_IMAGE_TAG"] == tag


def test_platform_includes_initialization_grants():
    init = ROOT / "infrastructure/init"
    rules = ROOT / "infrastructure/images/runtime/platform/Dockerfile.dockerignore"
    included = set(rules.read_text().splitlines())
    for filename in (
        "grafana_readonly.sql",
        "delivery_privileges.sql",
        "alert_privileges.sql",
        "ml_privileges.sql",
    ):
        policy = init / filename
        assert policy.is_file()
        assert "!" + policy.relative_to(ROOT).as_posix() in included
