"""Instancia desechable de postgres-platform y sondas de custodia de G0."""

import json
import os
import secrets
import subprocess
import sys
import tempfile
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from uuid import UUID, uuid4

import psycopg
from pe.axiz.data_engineering.security.crypto.keysets import KeyUnavailable
from psycopg import sql

from infrastructure.init.crypto import directories
from infrastructure.init.roles import PREVIEW_ROLES, ensure_incident_roles, ensure_preview_roles
from scripts.evidence import ROOT

COMPOSE = ROOT / "tests/integration/custody/compose.yaml"
OVERLAYS = ROOT / "infrastructure/compose"
WHEEL = ROOT / "artifacts/wheels/axiz_data_engineering-0.1.0-py3-none-any.whl"


@dataclass(frozen=True)
class Lab:
    project: UUID
    private: Path
    deps: Path

    @property
    def root(self) -> Path:
        return self.private / "crypto"

    def compose(self, *args, request=None):
        files = ["-f", str(COMPOSE), "-f", str(OVERLAYS / "crypto.yaml")]
        if request and request.get("rotate_to"):
            files.extend(["-f", str(OVERLAYS / "crypto-write.yaml")])
        run = subprocess.run(
            ["docker", "compose", "-p", f"edep-keys-{self.project.hex}", *files, *args],
            env={
                **os.environ,
                "G0_PRIVATE": str(self.private),
                "G0_DEPS": str(self.deps),
                "CRYPTO_HOST_ROOT": str(self.root),
                "G0_UID": str(os.getuid()),
                "G0_GID": str(os.getgid()),
            },
            input=json.dumps(request) if request else None,
            timeout=100,
            text=True,
            stdout=subprocess.PIPE,
        )
        if run.returncode == 3 and run.stdout.strip() == "KEY_UNAVAILABLE":
            raise KeyUnavailable("El inicializador rechazó la clave")
        run.check_returncode()
        return run.stdout.strip()

    def probe(self, role, **params):
        return json.loads(
            self.compose(
                "run",
                "--rm",
                "-T",
                "--no-deps",
                role,
                request={"role": role, "project": str(self.project), **params},
            )
        )

    def connection(self, database, *, admin=False, preview=None):
        port = self.compose("port", "postgres-platform", "5432").rsplit(":", 1)[1]
        name, role = ("admin", "postgres") if admin else ("initializer", "platform_init")
        if preview is not None:
            if preview not in PREVIEW_ROLES or admin:
                raise ValueError("Rol no autorizado")
            name = role = preview
        return psycopg.connect(
            dbname=database,
            host="127.0.0.1",
            port=int(port),
            user=role,
            password=(self.private / name).read_text(),
            connect_timeout=8,
            autocommit=True,
        )

    def start(self):
        self.compose("up", "-d", "--wait", "--wait-timeout", "70", "postgres-platform")

    def prepare(self):
        self.root.mkdir(mode=0o700)
        directories(self.root, prepare=True)
        for name in ("admin", "initializer", *PREVIEW_ROLES):
            with os.fdopen(
                os.open(self.private / name, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "w"
            ) as out:
                out.write(secrets.token_hex(24))
        self.start()
        with self.connection("postgres", admin=True) as conn:
            ensure_preview_roles(
                conn, {name: (self.private / name).read_text() for name in PREVIEW_ROLES}
            )
            ensure_preview_roles(conn, {})
            ensure_incident_roles(conn)
            conn.execute("CREATE ROLE ingest NOLOGIN")
            verifier = conn.pgconn.encrypt_password(
                (self.private / "initializer").read_bytes(), b"platform_init", b"scram-sha-256"
            )
            conn.execute(
                sql.SQL("CREATE ROLE platform_init LOGIN PASSWORD {}").format(
                    sql.Literal(verifier.decode())
                )
            )
            for db in ("warehouse", "platform_control"):
                conn.execute(
                    sql.SQL("CREATE DATABASE {} OWNER platform_init").format(sql.Identifier(db))
                )
                conn.execute(
                    sql.SQL("REVOKE ALL ON DATABASE {} FROM PUBLIC").format(sql.Identifier(db))
                )


@contextmanager
def laboratory():
    private = ROOT / ".secrets"
    private.mkdir(exist_ok=True, mode=0o700)
    if (
        private.is_symlink()
        or private.stat().st_uid != os.geteuid()
        or private.stat().st_mode & 0o077
    ):
        raise PermissionError("Directorio de secretos no privado")
    with (
        tempfile.TemporaryDirectory(prefix="g0-", dir=private) as tmp,
        tempfile.TemporaryDirectory(prefix="deps-", dir=ROOT / "artifacts") as deps,
    ):
        lab = Lab(uuid4(), Path(tmp), Path(deps))
        install = ["uv", "pip", "install", "--target", deps, "--python", sys.executable]
        subprocess.run(
            [*install, "--require-hashes", "-r", "locks/requirements-init.lock"],
            check=True,
            timeout=120,
        )
        subprocess.run([*install, "--no-deps", "--offline", str(WHEEL)], check=True, timeout=60)
        try:
            lab.prepare()
            yield lab
        finally:
            lab.compose("down", "--volumes", "--timeout", "5")
