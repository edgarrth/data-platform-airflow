"""Frontera entre Airflow y la admisión durable de archivos de liquidaciones."""

import hashlib
import json
import os
from contextlib import closing, contextmanager
from datetime import UTC, datetime
from pathlib import Path

from pe.axiz.data_engineering.airflow.sftp_probe import check_host_policy
from pe.axiz.data_engineering.security.crypto.keysets import KeyProvider
from psycopg.rows import dict_row

from . import protected
from . import sftp_control as state
from .connections import db, storage


def route(dataset="settlements"):
    return state.Route.load(Path(os.environ["SFTP_ROUTES"]), os.environ, dataset)


@contextmanager
def remote():
    from airflow.providers.sftp.hooks.sftp import SFTPHook
    from airflow.sdk import Connection

    check_host_policy(Connection.get(state.SOURCE).extra_dejson)
    with SFTPHook(ssh_conn_id=state.SOURCE, conn_timeout=10).get_managed_conn() as sftp:
        sftp.get_channel().settimeout(int(os.environ["SFTP_TRANSFER_TIMEOUT_SECONDS"]))
        yield sftp


def scan(owner, observed):
    settings = route()
    with db() as conn, remote() as sftp:
        count = 0
        for dataset in ("settlements", "fees", "adjustments"):
            state.discover(conn, sftp, route(dataset))
            observed(dataset, datetime.now(UTC).isoformat())
            count += state.pending_signals(conn, dataset=dataset)
        return count, state.rehash_due(conn, settings, owner)


def stable(conn, sftp, ids, dataset="settlements"):
    result = []
    settings = route(dataset)
    with conn.cursor(row_factory=dict_row) as cur:
        for candidate in ids:
            row = cur.execute(
                """
                SELECT * FROM control.sftp_observation WHERE candidate_id=%s
                AND status='STABLE_CANDIDATE' AND current_generation
            """,
                (candidate,),
            ).fetchone()
            if not row or row["dataset_id"] != dataset:
                continue
            before = protected.remote(sftp, row["remote_path"])
            if before != state.history(row).attributes:
                state.register(conn, settings, row["remote_path"], row["expected_window"], before)
            elif state.history(row).eligible(settings.stability, allow_empty=dataset == "fees"):
                result.append(candidate)
    return result


def encrypt(ref):
    with db() as conn, remote() as sftp, closing(storage()) as s3:
        rows = conn.execute("""
            SELECT alias,version,sha256 FROM control.crypto_key_registry
            WHERE alias='settlements_raw' AND status='ACTIVE'
        """).fetchall()
        if len(rows) != 1:
            raise ValueError("Falta una clave raw activa")
        alias, version, digest = rows[0]
        provider = KeyProvider(
            {"raw": Path(os.environ["CRYPTO_RAW_DIR"])}, {(alias, version): digest}
        )
        return protected.transfer(conn, sftp, s3, provider, version, route(), ref)


def verify_checksum(ref):
    with db() as conn, closing(storage()) as s3:
        receipt = protected.pending(conn, ref)
        protected.check_object(
            s3,
            receipt["object_uri"].removeprefix("s3://bronze/"),
            receipt["object_bytes"],
            receipt["object_sha256"],
            route(),
        )
    return ref


def extract_safe(ref):
    """El CSV protegido v2 no usa contenedor comprimido. Resolver sólo el manifest."""
    with db() as conn, closing(storage()) as s3:
        receipt = protected.pending(conn, ref)
        obj = s3.get_object(
            Bucket="bronze", Key=receipt["manifest_uri"].removeprefix("s3://bronze/")
        )
        with closing(obj["Body"]) as body:
            data = body.read(65537)
        if len(data) > 65536 or hashlib.sha256(data).digest() != receipt["manifest_sha256"]:
            raise ValueError("Manifest inválido")
        meta = json.loads(data)
        if (
            meta["stored_format"] != "tink-streaming-aead"
            or meta["source_format"] != "csv"
            or meta["capture_id"] != ref["candidate"]
            or meta["uri"] != receipt["object_uri"]
            or meta["sha256"] != receipt["object_sha256"].hex()
            or meta["contract_version"] != "2"
        ):
            raise ValueError("Contrato protegido inconsistente")
    return ref
