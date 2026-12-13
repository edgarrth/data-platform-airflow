"""Migración real, API y recuperación del catálogo aislado. No se publica ningún puerto."""

import base64
import json
import os
import secrets
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from cryptography.hazmat.primitives import serialization as fmt
from cryptography.hazmat.primitives.asymmetric import rsa

from scripts.evidence import ROOT, record


def create_keys(folder):
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    values = {
        "pg_admin": secrets.token_hex(24).encode(),
        "om_db": secrets.token_hex(24).encode(),
        "om_fernet": base64.b64encode(os.urandom(32)),
        "om_private": key.private_bytes(
            fmt.Encoding.DER, fmt.PrivateFormat.PKCS8, fmt.NoEncryption()
        ),
        "om_public": key.public_key().public_bytes(
            fmt.Encoding.DER, fmt.PublicFormat.SubjectPublicKeyInfo
        ),
    }
    for name, data in values.items():
        path = folder / name
        path.write_bytes(data)
        path.chmod(0o444)


def check(folder, evidence):
    create_keys(folder)
    project = "edep-om-" + uuid4().hex
    key_id = str(uuid4())
    args = [
        "docker",
        "compose",
        "-p",
        project,
        "-f",
        "infrastructure/compose/metadata.yaml",
        "-f",
        "tests/integration/metadata/compose.yaml",
    ]
    env = {**os.environ, "OM_PRIVATE": str(folder), "OM_JWT_ID": key_id}

    def compose(*cmd):
        return subprocess.run(
            [*args, *cmd], check=True, timeout=320, text=True, stdout=subprocess.PIPE, env=env
        ).stdout.strip()

    def api(path):
        return json.loads(
            compose(
                "exec",
                "-T",
                "openmetadata-server",
                "wget",
                "-qO-",
                "http://127.0.0.1:8585/api/v1/" + path,
            )
        )

    try:
        compose(
            "up",
            "--wait",
            "--wait-timeout",
            "140",
            "-d",
            "postgres-platform",
            "openmetadata-search",
        )
        print("PostgreSQL y buscador listos", flush=True)
        for _ in range(2):
            compose("run", "--rm", "--no-deps", "openmetadata-migrate")
            print("Migración completada", flush=True)
        compose("up", "--no-deps", "--wait", "--wait-timeout", "180", "-d", "openmetadata-server")
        for again in (False, True):
            if again:
                compose("stop", "--timeout", "25", "openmetadata-server")
                compose(
                    "up",
                    "--no-deps",
                    "--wait",
                    "--wait-timeout",
                    "180",
                    "-d",
                    "openmetadata-server",
                )
            version = api("system/version")["version"]
            jwks = api("system/config/jwks")
            if not version.startswith("2.1.1") or key_id not in [k["kid"] for k in jwks["keys"]]:
                raise ValueError("Versión o identidad inesperada del servidor")
            print("Versión verificada", version, flush=True)
        evidence.update(version=version, verified_jwks=True, restart=True, migrations=2)
    except Exception:
        for service in ("openmetadata-server", "openmetadata-search", "postgres-platform"):
            for line in compose("logs", "--tail", "100", service).splitlines():
                if any(
                    k in line for k in ("Exception", "ERROR", "Caused by", "denied")
                ) and not any(
                    k in line.lower() for k in ("token", "key", "secret", "password", "connection=")
                ):
                    print(line[:220])
        raise
    finally:
        compose("down", "--volumes", "--timeout", "20")


def main():
    evidence = {"scope": "openmetadata_postgres16_search_isolated", "status": "FAIL"}
    try:
        with TemporaryDirectory(dir=ROOT / "artifacts") as tmp:
            check(Path(tmp), evidence)
        evidence["status"] = "PASS"
    finally:
        print("Evidencia", record("metadata", evidence).relative_to(ROOT))


if __name__ == "__main__":
    main()
