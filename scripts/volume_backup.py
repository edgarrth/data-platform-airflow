"""Copia física de un proyecto detenido y restauración en volúmenes nuevos."""

import argparse
import hashlib
import json
import os
import re
import subprocess
import tarfile
import time
from contextlib import ExitStack, closing
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

from scripts.evidence import ROOT, record
from scripts.host_network import HOST
from scripts.status import COMPOSE

PROJECT = r"[a-z0-9][a-z0-9_-]{0,62}"
VOLUME = r"[a-z][a-z0-9-]{0,62}"
DATABASES = {"platform-db", "airflow-db", "source-db"}
REQUIRED = DATABASES | {"objects", "flink-checkpoints", "streaming-checkpoints", "kafka-data"}
PG_IMAGE = r"postgres:16-alpine@sha256:[a-f0-9]{64}"
STORAGE_IMAGE = r"rustfs/rustfs:[0-9.]+@sha256:[a-f0-9]{64}"
RESTORE_LABEL = "edep.restore.session"
FLINK_STATUS = """SELECT coalesce(json_agg(json_build_object(
    'job_key',j.job_key,'expected_generation',j.generation,'state',j.state,'job_id',j.job_id,
    'model_release',j.model_release,'savepoint',j.savepoint_path,
    'run_id',o.run_id,'approval_id',o.approval_id) ORDER BY j.job_key),'[]'::json)
    FROM control.flink_job j LEFT JOIN LATERAL (
        SELECT run_id,approval_id FROM control.flink_operation o
        WHERE o.job_key=j.job_key AND o.generation=j.generation AND o.action='STOP_WITH_SAVEPOINT'
          AND o.finished_at IS NOT NULL AND o.approval_id IS NOT NULL AND o.savepoint_path=j.savepoint_path
        ORDER BY o.finished_at DESC LIMIT 1
    ) o ON true"""


def command(*argv, timeout=60, **kwargs):
    return subprocess.run(
        argv, cwd=ROOT, check=True, timeout=timeout, stdout=subprocess.PIPE, **kwargs
    ).stdout


def checksum(path):
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def containers(project):
    ids = (
        command("docker", "ps", "-aq", "--filter", f"label=com.docker.compose.project={project}")
        .decode()
        .split()
    )
    if not ids:
        return []
    return sorted(
        command(
            "docker",
            "inspect",
            "--type",
            "container",
            "--format",
            "{{.Id}} {{.State.StartedAt}} {{.State.FinishedAt}} {{.State.Status}} {{.RestartCount}}",
            *ids,
        )
        .decode()
        .splitlines()
    )


def fsync_dir(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def write_json(path, value):
    staged = path.with_name(f".{path.name}.{uuid4().hex}")
    try:
        with os.fdopen(os.open(staged, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as stream:
            json.dump(value, stream, indent=2, ensure_ascii=False, allow_nan=False)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        staged.replace(path)
        fsync_dir(path.parent)
    finally:
        staged.unlink(missing_ok=True)


def confirmed_stops(jobs):
    if any(
        (row["expected_generation"] == 0 and row["state"] != "NEW")
        or (
            row["expected_generation"] > 0
            and (
                row["state"] != "STOPPED"
                or not all(row[key] for key in ("savepoint", "run_id", "approval_id"))
            )
        )
        for row in jobs
    ):
        raise ValueError("El snapshot requiere una parada F01 confirmada para cada job iniciado")
    return jobs


def mounts(project):
    rows = (
        command(
            "docker",
            "volume",
            "ls",
            "--filter",
            f"label=com.docker.compose.project={project}",
            "--format",
            '{{.Name}} {{.Label "com.docker.compose.volume"}}',
        )
        .decode()
        .splitlines()
    )
    found = {}
    for row in rows:
        volume, key = row.split()
        if not re.fullmatch(VOLUME, key) or volume != project + "_" + key or key in found:
            raise ValueError("El proyecto tiene un volumen ajeno a su inventario")
        found[key] = volume
    return found


def stopped(project, volumes):
    if (ROOT / "artifacts/host/supervisor.pid").exists():
        raise ValueError("Detener el supervisor host antes de la copia")
    if command("docker", "ps", "-q", "--filter", f"label=com.docker.compose.project={project}"):
        raise ValueError("El proyecto sigue activo. Completar la parada con savepoint")
    for volume in volumes.values():
        if command("docker", "ps", "-q", "--filter", "volume=" + volume):
            raise ValueError("Hay un escritor con el volumen montado")
    if not volumes.keys() >= REQUIRED:
        raise ValueError("Faltan volúmenes de datos o checkpoints")


def archive_command(image, volume):
    return [
        "docker",
        "run",
        "--rm",
        "--pull=never",
        "--network=none",
        "--user=0",
        "--mount",
        f"type=volume,source={volume},target=/state,readonly",
        "--entrypoint",
        "tar",
        image,
        "-C",
        "/state",
        "-czf",
        "-",
        ".",
    ]


def inventory(stream):
    objects = {}
    with tarfile.open(fileobj=stream, mode="r|gz") as archive_file:
        for entry in archive_file:
            tarfile.data_filter(entry, "/backup")
            if entry.name in objects:
                raise ValueError("Ruta duplicada en el volumen")
            sha = None
            if entry.isfile():
                digest = hashlib.sha256()
                with archive_file.extractfile(entry) as data:
                    for block in iter(lambda: data.read(2**20), b""):
                        digest.update(block)
                sha = digest.hexdigest()
            objects[entry.name] = (
                entry.type,
                entry.size,
                entry.uid,
                entry.gid,
                entry.mode,
                entry.linkname,
                sha,
            )
    return objects


def readback(image, volume):
    with subprocess.Popen(
        archive_command(image, volume), cwd=ROOT, stdout=subprocess.PIPE
    ) as process:
        try:
            with process.stdout as data:
                files = inventory(data)
        except BaseException:
            process.terminate()
            raise
        if process.wait(timeout=30):
            raise RuntimeError("No se pudo verificar el volumen")
    return files


def restore_link_owners(image, volume, expected, actual):
    owners = []
    for name, entry in expected.items():
        restored = actual.get(name)
        if entry[0] == tarfile.SYMTYPE and restored and entry[2:4] != restored[2:4]:
            owners.extend((f"{entry[2]}:{entry[3]}", name))
    if owners:
        command(
            "docker",
            "run",
            "--rm",
            "--pull=never",
            "--network=none",
            "--user=0",
            "--mount",
            f"type=volume,source={volume},target=/state",
            "--entrypoint",
            "sh",
            image,
            "-ec",
            'while [ "$#" -gt 0 ]; do chown -h "$1" "/state/$2"; shift 2; done',
            "link-owners",
            *owners,
        )
        return readback(image, volume)
    return actual


def restart_postgres(image, project):
    reports = {}
    for key in sorted(DATABASES):
        runtime = "edep-pg-verify-" + uuid4().hex
        options = ["-c", "listen_addresses=", "-c", "shared_buffers=32MB"]
        if key == "source-db":
            options.extend(["-c", "wal_level=logical"])
        command(
            "docker",
            "run",
            "-d",
            "--pull=never",
            "--network=none",
            "--name",
            runtime,
            "--mount",
            f"type=volume,source={project}_{key},target=/var/lib/postgresql/data",
            image,
            "postgres",
            *options,
        )
        try:
            psql = (
                "docker",
                "exec",
                runtime,
                "psql",
                "-XAtq",
                "-U",
                "postgres",
                "-v",
                "ON_ERROR_STOP=1",
            )
            for _ in range(60):
                result = subprocess.run(
                    [
                        *psql,
                        "-d",
                        "postgres",
                        "-c",
                        "SELECT datname FROM pg_database WHERE NOT datistemplate ORDER BY datname;",
                    ],
                    cwd=ROOT,
                    capture_output=True,
                    timeout=5,
                )
                if result.returncode == 0:
                    break
                if (
                    command("docker", "inspect", "--format", "{{.State.Running}}", runtime).strip()
                    != b"true"
                ):
                    raise RuntimeError("PostgreSQL se detuvo durante la verificación de " + key)
                time.sleep(1)
            else:
                raise TimeoutError("PostgreSQL no inició para " + key)
            reports[key] = {"databases": result.stdout.decode().splitlines()}
            if key == "platform-db":
                reports[key]["flink"] = confirmed_stops(
                    json.loads(
                        command(
                            *psql,
                            "-d",
                            "platform_control",
                            "-c",
                            FLINK_STATUS,
                        )
                    )
                )
                reports[key]["semantic_release"] = (
                    command(
                        *psql,
                        "-d",
                        "warehouse",
                        "-c",
                        "BEGIN READ ONLY; SET LOCAL ROLE semantic_reader; "
                        "SELECT semantic_release_id FROM semantic.release_context;",
                    )
                    .decode()
                    .strip()
                    or None
                )
        finally:
            try:
                command("docker", "stop", "--time", "10", runtime)
            finally:
                command("docker", "rm", "--force", runtime)
    return reports


def savepoint_contents(report, project, jobs):
    paths = [job["savepoint"] for job in jobs if job["expected_generation"] > 0]
    if not paths:
        return {}
    image = report.get("storage_image", "")
    if not re.fullmatch(STORAGE_IMAGE, image):
        raise ValueError("Imagen de verificación RustFS sin digest fijado")
    from botocore.exceptions import BotoCoreError, ClientError

    from scripts.lakehouse.catalog import storage

    secrets = Path(os.environ.get("RUSTFS_PRIVATE", ROOT / ".secrets/platform/storage"))
    credentials = {
        "AccessKeyId": (secrets / "access").read_text().strip(),
        "SecretAccessKey": (secrets / "secret").read_text().strip(),
    }
    runtime = "edep-rustfs-verify-" + uuid4().hex
    command(
        "docker",
        "run",
        "-d",
        "--pull=never",
        "--name",
        runtime,
        "--memory",
        "450m",
        "--publish",
        "127.0.0.1::9000",
        "--mount",
        f"type=volume,source={project}_objects,target=/data",
        "--mount",
        f"type=bind,source={secrets.resolve()}/access,target=/run/secrets/rustfs_access,readonly",
        "--mount",
        f"type=bind,source={secrets.resolve()}/secret,target=/run/secrets/rustfs_secret,readonly",
        "-e",
        "RUSTFS_ACCESS_KEY_FILE=/run/secrets/rustfs_access",
        "-e",
        "RUSTFS_SECRET_KEY_FILE=/run/secrets/rustfs_secret",
        "-e",
        "RUSTFS_VOLUMES=/data",
        "-e",
        "RUSTFS_ADDRESS=:9000",
        "-e",
        "RUSTFS_CONSOLE_ENABLE=false",
        image,
    )
    try:
        endpoint = command("docker", "port", runtime, "9000/tcp").decode().strip()
        if not re.fullmatch(r"127\.0\.0\.1:[0-9]+", endpoint):
            raise ValueError("Puerto de verificación RustFS inválido")
        with closing(storage(credentials, endpoint="http://" + endpoint)) as client:
            deadline = time.monotonic() + 90
            while True:
                try:
                    client.head_bucket(Bucket="artifacts")
                    break
                except (BotoCoreError, ClientError):
                    if time.monotonic() >= deadline:
                        raise
                    time.sleep(2)
            found = {}
            for path in paths:
                match = re.fullmatch(
                    r"s3://artifacts/(savepoints/flink/[a-z_]+/[0-9]+/savepoint-[a-zA-Z0-9_-]+)/?",
                    path,
                )
                if not match:
                    raise ValueError("Ruta de savepoint fuera del inventario")
                prefix = match[1] + "/"
                files = {}
                for page in client.get_paginator("list_objects_v2").paginate(
                    Bucket="artifacts", Prefix=prefix
                ):
                    for item in page.get("Contents", []):
                        name = item["Key"]
                        if not name.endswith("/"):
                            response = client.get_object(Bucket="artifacts", Key=name)
                            with closing(response["Body"]) as body:
                                sha = hashlib.sha256()
                                for chunk in body.iter_chunks():
                                    sha.update(chunk)
                            files[name.removeprefix(prefix)] = sha.hexdigest()
                if "_metadata" not in files:
                    raise ValueError("Savepoint sin metadatos en el almacén restaurado")
                found[path] = files
            return found
    finally:
        command("docker", "rm", "--force", runtime)


def backup(mode, project, path, *, savepoints=None):
    compose = HOST if mode == "host" else COMPOSE
    config = json.loads(command(*compose, "-p", project, "config", "--format", "json"))
    volumes = mounts(project)
    if set(config["volumes"]) != set(volumes):
        raise ValueError("El inventario de volúmenes no corresponde a Compose")
    image = config["services"]["postgres-platform"]["image"]
    if not re.fullmatch(PG_IMAGE, image):
        raise ValueError("Imagen de copia sin digest fijado")
    stopped(project, volumes)
    source_containers = containers(project)
    path.mkdir(mode=0o700)
    fsync_dir(path.parent)
    report = {
        "project": project,
        "mode": mode,
        "created_at": datetime.now(UTC).isoformat(),
        "image": image,
        "storage_image": config["services"]["rustfs"]["image"],
        "savepoints": savepoints,
        "volumes": {},
    }
    for key, name in sorted(volumes.items()):
        stopped(project, volumes)
        file = path / f"{key}.tar.gz"
        with file.open("xb") as output:
            subprocess.run(
                archive_command(image, name), cwd=ROOT, check=True, stdout=output, timeout=600
            )
            output.flush()
            os.fsync(output.fileno())
        with file.open("rb") as data:
            report["volumes"][key] = {"sha256": checksum(file), "entries": len(inventory(data))}
    stopped(project, volumes)
    if containers(project) != source_containers:
        raise ValueError("El proyecto cambió durante la copia")
    verification = restore(path, "edep-restore-" + uuid4().hex, discard=True, manifest=report)
    report["savepoints"] = verification["databases"]["platform-db"]["flink"]
    report["savepoint_contents"] = verification["savepoint_contents"]
    write_json(path / "manifest.json", report)
    return report


def verify_volume_owner(volume, session):
    actual = command(
        "docker",
        "volume",
        "inspect",
        "--format",
        '{{index .Labels "' + RESTORE_LABEL + '"}}',
        volume,
    )
    if actual.decode().strip() != session:
        raise ValueError("El volumen pertenece a otra restauración")


def discard_volume(volume, session):
    verify_volume_owner(volume, session)
    command("docker", "volume", "rm", volume)


def restore(path, project, *, discard=False, manifest=None):
    report = manifest if manifest is not None else json.loads((path / "manifest.json").read_text())
    image = report["image"]
    parts = report["volumes"]
    if (
        not re.fullmatch(PG_IMAGE, image)
        or not parts.keys() >= REQUIRED
        or any(not re.fullmatch(VOLUME, key) for key in parts)
        or not project.startswith("edep-restore-")
        or project == report["project"]
        or mounts(project)
        or containers(project)
    ):
        raise ValueError("La restauración requiere un proyecto nuevo y un manifiesto compatible")
    initial = {}
    for key, expected in parts.items():
        file = path / f"{key}.tar.gz"
        if file.is_symlink() or checksum(file) != expected["sha256"]:
            raise ValueError("El respaldo no conserva la huella de " + key)
        with file.open("rb") as data:
            initial[key] = inventory(data)
        if len(initial[key]) != expected["entries"]:
            raise ValueError("Inventario incompleto en " + key)
    session = uuid4().hex
    with ExitStack() as rollback:
        for key in parts:
            destination = project + "_" + key
            exists = subprocess.run(
                ["docker", "volume", "inspect", destination],
                capture_output=True,
                check=False,
                timeout=20,
            )
            if exists.returncode == 0:
                raise ValueError("El volumen de destino ya existe")
            command(
                "docker",
                "volume",
                "create",
                "--label",
                f"com.docker.compose.project={project}",
                "--label",
                f"com.docker.compose.volume={key}",
                "--label",
                f"{RESTORE_LABEL}={session}",
                destination,
            )
            verify_volume_owner(destination, session)
            rollback.callback(discard_volume, destination, session)
            with (path / f"{key}.tar.gz").open("rb") as data:
                subprocess.run(
                    [
                        "docker",
                        "run",
                        "--rm",
                        "--pull=never",
                        "--network=none",
                        "--user=0",
                        "-i",
                        "--mount",
                        f"type=volume,source={destination},target=/state",
                        "--entrypoint",
                        "tar",
                        image,
                        "-C",
                        "/state",
                        "-xzpf",
                        "-",
                    ],
                    cwd=ROOT,
                    check=True,
                    stdin=data,
                    timeout=600,
                )
            actual = readback(image, destination)
            if restore_link_owners(image, destination, initial[key], actual) != initial[key]:
                raise ValueError("El volumen restaurado diverge de " + key)
        databases = restart_postgres(image, project)
        if (
            report.get("savepoints") is not None
            and report["savepoints"] != databases["platform-db"]["flink"]
        ):
            raise ValueError("El respaldo no conserva la evidencia F01 registrada")
        contents = savepoint_contents(report, project, databases["platform-db"]["flink"])
        if manifest is None and report.get("savepoint_contents", {}) != contents:
            raise ValueError("El contenido del savepoint restaurado diverge")
        if not discard:
            rollback.pop_all()
    return {
        "restored_project": project,
        "source_project": report["project"],
        "volumes": sorted(parts),
        "databases": databases,
        "savepoint_contents": contents,
        "verified": True,
        "discarded": discard,
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=("backup", "restore", "verify", "resume"))
    parser.add_argument("--path", type=Path)
    parser.add_argument("--project", default=os.getenv("COMPOSE_PROJECT_NAME", "edep"))
    parser.add_argument("--mode", choices=("compose", "host"), default="compose")
    parser.add_argument("--quiesce", action="store_true")
    args = parser.parse_args()
    project = "edep-restore-" + uuid4().hex if args.action == "verify" else args.project
    if not re.fullmatch(PROJECT, project):
        parser.error("Nombre de proyecto inválido")
    os.umask(0o077)
    if args.action == "resume":
        from scripts.coordinated_backup import resume

        print(record("coordinated-volume-backup-resume", resume(project)))
        return
    if args.path is None:
        parser.error("Se requiere --path")
    path = args.path.resolve()
    if args.action == "backup":
        if args.quiesce:
            if args.mode != "compose":
                parser.error("La coordinación automática usa Compose")
            from scripts.coordinated_backup import capture

            print(record("coordinated-volume-backup", capture(project, path)))
        else:
            print(record("volume-backup", backup(args.mode, project, path)))
        print(path / "manifest.json")
    else:
        print(record("volume-restore", restore(path, project, discard=args.action == "verify")))


if __name__ == "__main__":
    main()
