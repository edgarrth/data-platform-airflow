"""Servidor temporal del contrato SFTP con dos cuentas y clave de host fijada."""

import base64
import os
import subprocess
from contextlib import contextmanager
from pathlib import Path
from uuid import uuid4

import paramiko

from scripts.evidence import ROOT


@contextmanager
def connected(private: Path, role: str, host_key):
    port = int((private / "sftp_port").read_text())
    with paramiko.SSHClient() as client:
        client.get_host_keys().add(f"[127.0.0.1]:{port}", host_key.get_name(), host_key)
        client.connect(
            "127.0.0.1",
            port=port,
            username=role,
            key_filename=str(private / role),
            allow_agent=False,
            look_for_keys=False,
            timeout=8,
            auth_timeout=8,
        )
        with client.open_sftp() as sftp:
            sftp.get_channel().settimeout(10)
            yield sftp


@contextmanager
def server(private: Path, network=None, *, exporter=False):
    project = "edep-sftp-" + uuid4().hex
    roles = ("collector", "depositor", "exporter") if exporter else ("collector", "depositor")
    for role in roles:
        subprocess.run(
            ["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", str(private / role)], check=True
        )

    def compose(*args):
        overlays = ["-f", str(ROOT / "tests/integration/rest/network.yaml")] if network else []
        if exporter:
            overlays.extend(["-f", str(ROOT / "tests/integration/rest/sftp-exporter.yaml")])
        return subprocess.run(
            [
                "docker",
                "compose",
                "-p",
                project,
                "-f",
                str(ROOT / "infrastructure/compose/sftp.yaml"),
                "-f",
                str(ROOT / "tests/integration/rest/sftp.yaml"),
                *overlays,
                *args,
            ],
            capture_output=True,
            check=True,
            text=True,
            timeout=60,
            env={**os.environ, "SFTP_PRIVATE": str(private), "G0_NETWORK": network or ""},
        ).stdout

    try:
        compose("up", "-d", "--wait", "--wait-timeout", "20", "sftp")
        (private / "sftp_port").write_text(
            compose("port", "sftp", "2222").strip().rsplit(":", 1)[1]
        )
        public = compose("exec", "-T", "sftp", "cat", "/data/host_key.pub").split()
        host_key = paramiko.Ed25519Key(data=base64.b64decode(public[1]))
        yield host_key
    except Exception:
        print(compose("logs", "--no-color", "--tail", "10", "sftp"))
        raise
    finally:
        compose("down", "--volumes", "--timeout", "3")


def check():
    from tempfile import TemporaryDirectory

    with TemporaryDirectory(dir=ROOT / ".secrets") as folder:
        private = Path(folder)
        with server(private) as host_key:
            with (
                connected(private, "depositor", host_key) as out,
                out.open("/inbound/g0.csv", "wb") as f,
            ):
                f.write(b"synthetic")
            with connected(private, "collector", host_key) as reader:
                with reader.open("/inbound/g0.csv", "rb") as f:
                    assert f.read() == b"synthetic"
                try:
                    reader.remove("/inbound/g0.csv")
                except OSError:
                    print("Read-only OK")
                else:
                    raise PermissionError("El consumidor tiene acceso de escritura")


if __name__ == "__main__":
    check()
