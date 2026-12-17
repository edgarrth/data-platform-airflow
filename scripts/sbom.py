"""Inventario CycloneDX reproducible de los componentes fijados en el paquete."""

import argparse
import json
import re
from collections import defaultdict
from pathlib import Path
from urllib.parse import quote, urlparse

import yaml

from scripts.evidence import ROOT

SCHEMA = "https://cyclonedx.org/schema/bom-1.6.schema.json"
REQUIREMENT = re.compile(r"^([a-zA-Z0-9_.-]+)(?:\[[^]]+\])?==([^ ;\\\s]+)", re.MULTILINE)
WHEEL_HASH = re.compile(r"--hash=sha256:([0-9a-f]{64})(?=\s|$)")


def component(kind, ref, name, version, *, location=None, sha=None, group=None):
    result = {"type": kind, "bom-ref": ref, "name": name, "version": version}
    if ref.startswith("pkg:"):
        result["purl"] = ref
    if sha is not None:
        if not re.fullmatch("[a-f0-9]{64}", sha):
            raise ValueError("SHA-256 inválido en " + ref)
        result["hashes"] = [{"alg": "SHA-256", "content": sha}]
    if group:
        result["group"] = group
    if location:
        result["externalReferences"] = [{"type": "distribution", "url": location}]
    return result


def locked_components(root):
    python = defaultdict(set)
    package_hashes = defaultdict(set)
    for path in sorted((root / "locks").glob("requirements-*.lock")):
        content = path.read_text()
        entries = list(REQUIREMENT.finditer(content))
        for index, entry in enumerate(entries):
            name, version = entry.groups()
            key = re.sub(r"[-_.]+", "-", name.lower()), version
            end = entries[index + 1].start() if index + 1 < len(entries) else len(content)
            hashes = WHEEL_HASH.findall(content[entry.end() : end])
            if not hashes:
                raise ValueError(f"Paquete Python sin SHA-256 en {path.name}: {name}")
            python[key].add(path.name)
            package_hashes[key].update(hashes)
    if not python:
        raise ValueError("No se encontraron paquetes Python fijados")
    for (name, version), locks in sorted(python.items()):
        item = component("library", f"pkg:pypi/{name}@{quote(version, safe='')}", name, version)
        item["properties"] = [{"name": "axiz:lock", "value": lock} for lock in sorted(locks)]
        item["hashes"] = [
            {"alg": "SHA-256", "content": sha} for sha in sorted(package_hashes[name, version])
        ]
        yield item

    conda = root / "locks/conda-linux-64.lock"
    for line in conda.read_text().splitlines():
        if not line or line.startswith(("#", "@")):
            continue
        url, sha = line.split("#")
        filename = (
            urlparse(url).path.rsplit("/", 1)[1].removesuffix(".conda").removesuffix(".tar.bz2")
        )
        name, version, build = filename.rsplit("-", 2)
        yield component("library", f"conda:{filename}", name, version, location=url, sha=sha) | {
            "properties": [{"name": "axiz:conda-build", "value": build}]
        }

    images = yaml.safe_load((root / "infrastructure/images.lock.yaml").read_text())["external"]
    for image, digest in sorted(images.items()):
        name, version = image.rsplit(":", 1)
        yield component(
            "container", f"oci:{image}@{digest}", name, version, sha=digest.removeprefix("sha256:")
        )

    for line in (root / "infrastructure/jars.lock").read_text().splitlines():
        if not line or line.startswith("#"):
            continue
        _, _, sha, url = line.split()
        parts = urlparse(url).path.split("/")[2:]
        group, name, version = ".".join(parts[:-3]), parts[-3], parts[-2]
        yield component(
            "library",
            f"pkg:maven/{group}/{name}@{version}",
            name,
            version,
            group=group,
            sha=sha,
            location=url,
        )

    for line in (root / "infrastructure/duckdb-extensions.lock").read_text().splitlines():
        sha, path = line.split()
        version, _, filename = path.split("/")
        name = filename.removesuffix(".duckdb_extension")
        yield component(
            "library",
            f"duckdb:{path}",
            name,
            version.removeprefix("v"),
            group="DuckDB",
            sha=sha,
            location=f"https://extensions.duckdb.org/{path}",
        )
    for line in (root / "infrastructure/rtm.lock").read_text().splitlines():
        sha, url = line.split()
        filename = urlparse(url).path.rsplit("/", 1)[1]
        yield {
            "type": "file",
            "bom-ref": f"rtm:{filename}",
            "name": filename,
            "hashes": [{"alg": "SHA-256", "content": sha}],
            "externalReferences": [{"type": "distribution", "url": url}],
            "properties": [{"name": "axiz:lock", "value": "infrastructure/rtm.lock"}],
        }


def document(root, candidate):
    items = sorted(locked_components(root), key=lambda item: item["bom-ref"])
    if len({item["bom-ref"] for item in items}) != len(items):
        raise ValueError("Referencias SBOM duplicadas")
    return {
        "$schema": SCHEMA,
        "bomFormat": "CycloneDX",
        "specVersion": "1.6",
        "version": 1,
        "metadata": {
            "component": {
                "type": "application",
                "name": "edep-airflow-poc",
                "version": "0.1.0",
                "bom-ref": "edep-airflow-poc",
            },
            "properties": [
                {"name": "axiz:candidate-sha256", "value": candidate},
                {
                    "name": "axiz:inventory-scope",
                    "value": "Componentes declarados en los locks del paquete",
                },
            ],
        },
        "components": items,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    from scripts.qualification import checksum

    candidate = ROOT / "artifacts/release/edep-airflow-poc-0.1.0-candidate.zip"
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(document(ROOT, checksum(candidate)), indent=2) + "\n")


if __name__ == "__main__":
    main()
