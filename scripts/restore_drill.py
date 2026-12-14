"""Ensayo lógico de PostgreSQL. Sólo escribe en un clúster desechable sin red."""

import hashlib
import json
import re
import subprocess
import time
from contextlib import contextmanager
from uuid import uuid4

from scripts.evidence import ROOT, record
from scripts.status import COMPOSE

BASES = {
    "platform_control": "postgres-platform",
    "warehouse": "postgres-platform",
    "polaris": "postgres-platform",
    "source": "postgres-source",
}
PSQL = ["psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-U", "postgres", "-d"]
FINGERPRINT = r"""
SET LOCAL TIME ZONE 'UTC';
SET LOCAL DateStyle='ISO, YMD';
SELECT format(
'SELECT %L,count(*),sum(hashtextextended(to_jsonb(t)::text,0)),sum(hashtextextended(to_jsonb(t)::text,42)) FROM %I.%I t',
n.nspname||'.'||c.relname, n.nspname,c.relname)
FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
WHERE c.relkind='r' AND n.nspname NOT IN ('pg_catalog','information_schema')
AND n.nspname NOT LIKE 'pg_toast%' ORDER BY n.nspname,c.relname
\gexec
"""


def command(args, data=None):
    return subprocess.run(
        args, cwd=ROOT, check=True, timeout=180, input=data, capture_output=True, text=True
    ).stdout.strip()


@contextmanager
def isolated():
    config = json.loads(command([*COMPOSE, "config", "--format", "json"]))
    image = config["services"]["postgres-platform"]["image"]
    if not re.fullmatch(r"postgres:16-alpine@sha256:[a-f0-9]{64}", image):
        raise ValueError("Imagen de restauración sin digest aprobado")
    name = "edep-restore-" + uuid4().hex
    uid = command(
        [
            "docker",
            "run",
            "--pull=never",
            "--rm",
            "-d",
            "--name",
            name,
            "--network=none",
            "--memory=1200m",
            "--tmpfs=/var/lib/postgresql/data:rw,size=850m",
            "-e",
            "POSTGRES_HOST_AUTH_METHOD=trust",
            image,
            "-c",
            "listen_addresses=",
            "-c",
            "wal_level=logical",
            "-c",
            "shared_buffers=32MB",
        ]
    )
    try:
        dest = ["docker", "exec", "-i", uid]
        for _ in range(60):
            try:
                if (
                    command(
                        [*dest, *PSQL, "postgres"],
                        "SELECT 1 WHERE pg_postmaster_start_time() IS NOT NULL AND split_part(pg_read_file('postmaster.pid'),chr(10),1)='1';",
                    )
                    == "1"
                ):
                    break
            except subprocess.CalledProcessError:
                pass
            time.sleep(1)
        else:
            raise TimeoutError("PostgreSQL temporal no disponible")
        yield dest
    finally:
        command(["docker", "stop", "--time", "5", uid])


@contextmanager
def snapshot(src, db):
    with subprocess.Popen(
        [*src, *PSQL, db],
        cwd=ROOT,
        text=True,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
    ) as session:
        try:
            session.stdin.write(
                "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; SELECT pg_export_snapshot();\n"
            )
            session.stdin.flush()
            token = session.stdout.readline().strip()
            if not re.fullmatch(r"[0-9A-F]+-[0-9A-F]+-[0-9]+", token):
                raise ValueError("No se pudo exportar la instantánea")
            yield token
        finally:
            session.stdin.close()
            session.wait(timeout=15)


def restore(src, dest, db, token):
    dump = [
        *src,
        "pg_dump",
        "-U",
        "postgres",
        "--format=custom",
        "--no-subscriptions",
        "--snapshot=" + token,
        "--lock-wait-timeout=5s",
        db,
    ]
    with subprocess.Popen(
        dump, cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL
    ) as stream:
        try:
            subprocess.run(
                [*dest, "pg_restore", "-U", "postgres", "-d", db, "--exit-on-error"],
                stdin=stream.stdout,
                capture_output=True,
                timeout=180,
                check=True,
            )
        except subprocess.CalledProcessError as err:
            raise RuntimeError(err.stderr.splitlines()[0][:200]) from err
        finally:
            stream.stdout.close()
        if stream.wait(timeout=10):
            raise RuntimeError("No se completó pg_dump")


def compare(source, restored):
    if not source or source != restored:
        raise ValueError("Contenido restaurado divergente")
    rows = source.splitlines()
    return dict(
        tables=len(rows),
        rows=sum(int(r.split("|")[1]) for r in rows),
        fingerprint=hashlib.sha256(source.encode()).hexdigest(),
    )


def drill():
    results = {}
    with isolated() as dest:
        for db, service in BASES.items():
            src = [*COMPOSE, "exec", "-T", service]
            roles = command(
                [*src, *PSQL, "postgres"],
                "SELECT rolname FROM pg_roles WHERE rolname NOT LIKE 'pg_%' AND rolname<>'postgres';",
            )
            for role in roles.splitlines():
                if not re.fullmatch("[a-z][a-z0-9_]*", role):
                    raise ValueError("Nombre de rol no admitido")
                command(
                    [*dest, *PSQL, "postgres"],
                    f"DO $$ BEGIN CREATE ROLE {role} NOLOGIN; EXCEPTION WHEN duplicate_object THEN NULL; END $$;",
                )
            command([*dest, *PSQL, "postgres"], "CREATE DATABASE " + db + ";")
            with snapshot(src, db) as token:
                before = command(
                    [*src, *PSQL, db],
                    f"BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; SET TRANSACTION SNAPSHOT '{token}';"
                    + FINGERPRINT,
                )
                restore(src, dest, db, token)
            after = command([*dest, *PSQL, db], "BEGIN READ ONLY;" + FINGERPRINT)
            results[db] = compare(before, after)
            print(db, results[db], flush=True)
        active = command(
            [*dest, *PSQL, "warehouse"],
            "BEGIN READ ONLY; SET LOCAL ROLE semantic_reader; SELECT semantic_release_id FROM semantic.release_context;",
        )
        if active and not re.fullmatch(r"[0-9a-f-]{36}", active):
            raise ValueError("Puntero semántico inválido")
    return dict(
        databases=results, semantic_release=active or None, scope="logical_snapshot_per_database"
    )


if __name__ == "__main__":
    print(record("restore-drill", drill()))
