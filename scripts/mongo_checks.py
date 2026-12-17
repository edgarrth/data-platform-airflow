"""Evidencia del conector real de MongoDB sobre una semilla aislada de G6."""

import hashlib
import json
import tarfile

from scripts.connect_plugins import DIGESTS
from scripts.evidence import ROOT
from scripts.lakehouse.dependencies import checksum

VERSION = "3.7.1.Final"
CONFIG = ROOT / "infrastructure/config/cdc/mongodb.json"
PLUGIN = "debezium-connector-mongodb"
COLLECTIONS = ("disputes", "investigations")


def license_files():
    path = ROOT / "artifacts/connect" / f"{PLUGIN}-{VERSION}-plugin.tar.gz"
    digest = checksum(path)
    if digest != DIGESTS["mongodb"]:
        raise ValueError("Paquete del conector incorrecto")
    with tarfile.open(path) as archive:
        license_text = archive.extractfile(PLUGIN + "/LICENSE.txt").read()
        notices = archive.extractfile(PLUGIN + "/LICENSE-3rd-PARTIES.txt").read()
    if not notices or not all(t in license_text[:200] for t in (b"Apache License", b"Version 2.0")):
        raise ValueError("Falta la evidencia de distribución")
    return dict(
        artifact=digest,
        license="Apache-2.0",
        text=hashlib.sha256(license_text).hexdigest(),
        third_party=hashlib.sha256(notices).hexdigest(),
    )


def inspect(dc, invoke, platform, mode, project):
    logs = invoke([*dc, "logs", "--no-log-prefix", "--no-color", "platform-init"])
    (access,) = [
        json.loads(line.removeprefix("mongo_access="))
        for line in logs.splitlines()
        if line.startswith("mongo_access=")
    ]
    result = json.loads(invoke([platform, "-m", "scripts.mongo_checks", mode, project], 200))
    return dict(access=access, distribution=license_files(), snapshot=result)


def covered(report, seed, bronze):
    access = report["access"]
    roles = {
        "source_cdc": {"*": ["changeStream", "find", "listCollections"]},
        "source_catalog": {
            "*": ["listCollections"],
            **{k: ["find", "listIndexes"] for k in COLLECTIONS},
        },
        "source_poll": {k: ["find"] for k in (*COLLECTIONS, "fraud_investigations")},
        "source_seed": {
            k: ["find", "insert", "remove", "update"]
            for k in (*COLLECTIONS, "fraud_investigations")
        },
    }
    snap = report["snapshot"]
    packages = report["distribution"]
    if (
        access["roles"] != roles
        or any(access[key].get(k) is not True for key in ("empty", "images") for k in COLLECTIONS)
        or snap["primary"] != "rs0"
        or snap["states"] != ["RUNNING", "RUNNING"]
        or snap["plugin"]
        != {
            "type": "source",
            "class": "io.debezium.connector.mongodb.MongoDbConnector",
            "version": VERSION,
        }
        or snap["config_sha256"] != checksum(CONFIG)
        or packages["artifact"] != DIGESTS["mongodb"]
        or packages["license"] != "Apache-2.0"
        or any(len(packages[key]) != 64 for key in ("text", "third_party"))
        or set(snap["collections"]) != set(COLLECTIONS)
    ):
        return False
    for name, count in (("disputes", seed["disputes"]), ("investigations", 1)):
        record = snap["collections"][name]
        ranges = record["partitions"]
        topic = "cdc.mongo.source_disputes." + name
        if (
            count <= 0
            or record["count"] != count
            or record["operations"] != {"r": count}
            or set(ranges) != {"0", "1", "2"}
            or any(lo != 0 or hi < lo for lo, hi in ranges.values())
            or sum(hi for _, hi in ranges.values()) != count
            or bronze["stream"][topic] != {"current": count}
        ):
            return False
    return True


def main():
    import os
    import re
    import subprocess
    import sys

    from scripts.host_runtime import command, inspect_services
    from scripts.status import COMPOSE

    mode, project = sys.argv[1:]
    if not re.fullmatch(r"edep-test-[0-9a-f]{16}", project) or project != os.getenv(
        "COMPOSE_PROJECT_NAME"
    ):
        raise ValueError("Se requiere el proyecto efímero")
    if mode == "host":
        args, env = command(inspect_services(), "ready", ["python", "-B", "-"])
    elif mode == "compose":
        args = [
            *COMPOSE,
            "-p",
            project,
            "run",
            "--rm",
            "--no-deps",
            "-T",
            "--entrypoint",
            "python",
            "ready",
            "-B",
            "-",
        ]
        env = None
    else:
        raise ValueError("Modalidad desconocida")
    script = (ROOT / "scripts/mongo_snapshot.py").read_text()
    print(subprocess.check_output(args, input=script, env=env, text=True, timeout=165))


if __name__ == "__main__":
    main()
