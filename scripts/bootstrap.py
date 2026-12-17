"""Alta única del laboratorio. No reconstruir credenciales sobre volúmenes existentes."""

import base64
import json
import os
import secrets
import subprocess
from pathlib import Path
from uuid import uuid4

from pe.axiz.simulators.api.secure_preview.identity import create_verifiers

from scripts.evidence import ROOT
from scripts.g0_metadata import create_keys
from scripts.lakehouse.cluster import prepare


def write(path: Path, value: str, *, shared=False):
    with path.open("x") as stream:
        stream.write(value)
    path.chmod(0o444 if shared else 0o600)


def generate(folder):
    for name in (
        "airflow",
        "events",
        "storage",
        "metadata",
        "source",
        "sftp",
        "runtime",
        "crypto",
        "crypto/raw",
        "crypto/field",
        "source/seed",
        "access",
        "catalog",
    ):
        (folder / name).mkdir(mode=0o700)
    create_keys(folder / "metadata")
    prepare(folder / "storage")
    write(folder / "catalog/realm.json", (folder / "storage/realm.json").read_text())
    af = folder / "airflow"
    for key in ("admin", "application", "broker", "jwt", "api", "airflow_admin"):
        write(af / key, secrets.token_hex(32), shared=True)
    write(af / "fernet", base64.urlsafe_b64encode(os.urandom(32)).decode(), shared=True)
    write(af / "cache", "requirepass " + (af / "broker").read_text() + "\n", shared=True)
    write(folder / "runtime/grafana_admin", secrets.token_hex(24), shared=True)
    write(folder / "runtime/om_admin", "Ed!2" + secrets.token_hex(16), shared=True)
    source = folder / "source"
    for key in (
        "source_admin",
        "source_token",
        "preview_reader",
        "preview_audit_writer",
        "source_seed",
        "master_reader",
        "source_cdc",
        "ingest",
        "publisher",
        "metrics",
        "stream_writer",
        "preview",
        "masked",
    ):
        write(source / key, secrets.token_hex(24), shared=key in ("source_admin", "metrics"))
    create_verifiers(
        source / "preview_accounts",
        {
            "preview": ("preview_reveal", (source / "preview").read_text()),
            "masked": ("preview_masked", (source / "masked").read_text()),
        },
    )
    write(source / "field_registry", "{}")
    for name in ("collector", "depositor", "host_key"):
        subprocess.run(
            [
                "ssh-keygen",
                "-q",
                "-t",
                "ed25519",
                "-N",
                "",
                "-C",
                "edep",
                "-f",
                str(folder / "sftp" / name),
            ],
            check=True,
            timeout=20,
        )
    events = folder / "events"
    for name in (
        "mongo_key",
        "mongo_admin",
        "mongo_seed",
        "mongo_poll",
        "mongo_catalog",
        "mongo_cdc",
    ):
        write(events / name, secrets.token_hex(36))
    users = {
        key: secrets.token_hex(32)
        for key in ("broker", "admin", "connect", "seed", "producer", "stream", "flink", "reader")
    }
    module = "org.apache.kafka.common.security.plain.PlainLoginModule required"
    for name, password in users.items():
        write(events / ("kafka_" + name), password, shared=name == "reader")
    logins = " ".join(f'user_{key}="{value}"' for key, value in users.items())
    write(
        events / "kafka_jaas",
        f'KafkaServer {{ {module} username="broker" password="{users["broker"]}" {logins}; }};',
        shared=True,
    )
    write(
        events / "client_jaas",
        f'KafkaClient {{ {module} username="connect" password="{users["connect"]}"; }};',
    )
    write(
        events / "cdc-mongo.properties",
        f"connection_string=mongodb://source_cdc:{(events / 'mongo_cdc').read_text()}@mongo-source:27017/source_disputes?replicaSet=rs0&authSource=source_disputes\n",
    )
    write(events / "cdc-pg.properties", "password=" + (source / "source_cdc").read_text() + "\n")
    ssh = " ".join((folder / "sftp/host_key.pub").read_text().split()[:2])
    for name, config in {
        "SFTP_SETTLEMENTS": dict(
            conn_type="sftp",
            host="sftp",
            port=2222,
            login="collector",
            extra=dict(
                no_host_key_check=False,
                allow_host_key_change=False,
                host_key=ssh,
                look_for_keys=False,
                key_file="/run/secrets/collector_key",
            ),
        ),
        "PG_PLATFORM_CONTROL": dict(
            conn_type="postgres",
            host="postgres-platform",
            port=5432,
            schema="platform_control",
            login="ingest",
            password=(source / "ingest").read_text(),
        ),
        "PG_SOURCE": dict(
            conn_type="postgres",
            host="postgres-source",
            port=5432,
            schema="source",
            login="master_reader",
            password=(source / "master_reader").read_text(),
        ),
        "HTTP_CUSTOMER_FX": dict(
            conn_type="http",
            host="source-api",
            port=8000,
            password=(source / "source_token").read_text(),
        ),
    }.items():
        write(af / name, json.dumps(config))
    for name in ("OBJECT_STORAGE", "stream_storage"):
        write(folder / "access" / name, "{}")
    write(
        folder / "identity",
        json.dumps(
            dict(
                EDEP_PROJECT_ID=str(uuid4()),
                KRAFT_CLUSTER_ID=base64.urlsafe_b64encode(uuid4().bytes).decode().rstrip("="),
                OM_JWT_ID=str(uuid4()),
            )
        ),
    )
    write(
        folder / "inventory",
        json.dumps(sorted(str(p.relative_to(folder)) for p in folder.rglob("*") if p.is_file())),
    )


def main():
    os.umask(0o077)
    base = ROOT / ".secrets"
    base.mkdir(mode=0o700, exist_ok=True)
    if base.is_symlink() or base.stat().st_mode & 0o077 or base.stat().st_uid != os.geteuid():
        raise PermissionError("Se requiere .secrets privado y propio")
    folder = base / "platform"
    env = ROOT / ".env"
    if not folder.exists():
        if env.exists():
            raise RuntimeError(
                "Existe .env sin inventario. Verificar la custodia antes de inicializar"
            )
        staging = base / ("new-" + uuid4().hex)
        staging.mkdir(mode=0o700)
        generate(staging)
        staging.rename(folder)
    for item in json.loads((folder / "inventory").read_text()):
        path = folder / item
        if path.is_symlink() or not path.is_file():
            raise RuntimeError("Inventario incompleto. Restaurar las credenciales originales")
    # Credenciales derivadas del inventario, sin rotar la cuenta Kafka al actualizar.
    login = folder / "events/flink_jaas"
    if not login.exists() or "org.apache.flink.kafka.shaded." not in login.read_text():
        password = (folder / "events/kafka_flink").read_text()
        temporary = login.with_name(uuid4().hex)
        write(
            temporary,
            'KafkaClient { org.apache.flink.kafka.shaded.org.apache.kafka.common.security.plain.PlainLoginModule required username="flink" password="'
            + password
            + '"; };',
            shared=True,
        )
        temporary.replace(login)
    for key in (
        "flink_access",
        "flink_secret",
        "flink_token",
        "spark_storage",
        "lab_storage",
        "lab_reader",
        "profile_reader",
        "operations_storage",
        "retention_storage",
        "ml_storage",
    ):
        if not (folder / "access" / key).exists():
            write(folder / "access" / key, "", shared=False)
    (folder / "spark").mkdir(mode=0o700, exist_ok=True)
    for name in ("airflow_observer", "airflow_recovery"):
        user = folder / "airflow" / name
        if not user.exists():
            write(user, secrets.token_hex(24), shared=True)
    exporter = folder / "sftp/exporter"
    if not exporter.exists() and not exporter.with_suffix(".pub").exists():
        subprocess.run(
            [
                "ssh-keygen",
                "-q",
                "-t",
                "ed25519",
                "-N",
                "",
                "-C",
                "edep-export",
                "-f",
                str(exporter),
            ],
            check=True,
            timeout=20,
        )
    if not exporter.is_file() or not exporter.with_suffix(".pub").is_file():
        raise RuntimeError("Falta parte del par de claves de entrega")
    for role in (
        "semantic_publisher",
        "semantic_reader",
        "delivery_reader",
        "ml_validator",
        "delivery_operator",
        "operations_approver",
        "alert_dispatcher",
        "alert_receiver",
        "alert_callback",
    ):
        if not (folder / "source" / role).exists():
            write(folder / "source" / role, secrets.token_hex(24))
    if not (folder / "runtime/om_publish").exists():
        write(folder / "runtime/om_publish", "Ed!6" + secrets.token_hex(20))
    if not (folder / "runtime/om_catalog_reader").exists():
        write(folder / "runtime/om_catalog_reader", "Ed!6" + secrets.token_hex(20))
    if not (folder / "runtime/source_metrics").exists():
        write(folder / "runtime/source_metrics", secrets.token_hex(32), shared=True)
    if not (folder / "runtime/ops_alert_token").exists():
        write(folder / "runtime/ops_alert_token", secrets.token_hex(32), shared=True)
    if not env.exists():
        values = json.loads((folder / "identity").read_text())
        values.update(RUNTIME_UID=os.getuid(), RUNTIME_GID=os.getgid(), PRIVATE_ROOT=folder)
        for name, sub in {
            "SOURCE_PRIVATE": "source",
            "SOURCE_SEED_DIR": "source/seed",
            "SFTP_PRIVATE": "sftp",
            "RUSTFS_PRIVATE": "storage",
            "EVENT_PRIVATE": "events",
            "OM_PRIVATE": "metadata",
            "CRYPTO_HOST_ROOT": "crypto",
        }.items():
            values[name] = folder / sub
        write(
            env,
            (ROOT / ".env.example").read_text()
            + "\n"
            + "".join(f"{k}={v}\n" for k, v in values.items()),
        )
    print("Inventario privado verificado")


if __name__ == "__main__":
    main()
