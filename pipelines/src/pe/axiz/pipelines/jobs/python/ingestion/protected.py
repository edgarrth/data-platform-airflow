"""Captura inmutable de liquidaciones v2. El único temporal contiene ciphertext."""

import hashlib
import json
import stat
from contextlib import closing
from datetime import timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from pe.axiz.data_engineering.ingestion.sftp import Verification, fingerprint, verify
from pe.axiz.data_engineering.security.crypto import RawContext, encrypt_raw_stream
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from ..bronze_paths import BATCH_ROOTS
from .sftp_control import SOURCE, attrs, history, locked, register


def remote(sftp, path):
    info = sftp.lstat(path)
    if not stat.S_ISREG(info.st_mode):
        raise ValueError("Se requiere archivo regular")
    return attrs(info)


def reread(sftp, row, route):
    path = row["remote_path"]
    before = remote(sftp, path)
    with sftp.open(path, "rb") as stream:
        digest = fingerprint(stream, before.size, route.max_bytes, route.chunk)
    after = remote(sftp, path)
    if after != before:
        raise ValueError("El archivo cambió durante la relectura")
    return digest, after


def rehash(conn, sftp, route, owner, reserved):
    verified = changed = 0
    for candidate in reserved:
        with conn.cursor(row_factory=dict_row) as cursor:
            row = cursor.execute(
                """
                SELECT * FROM control.sftp_observation WHERE current_generation
                AND candidate_id=%s AND claim_owner=%s AND lease_until>clock_timestamp()
            """,
                (candidate, owner),
            ).fetchone()
        if not row:
            continue
        if row["dataset_id"] != route.dataset:
            from .sftp_runtime import route as settings

            route = settings(row["dataset_id"])
        digest, attributes = reread(sftp, row, route)
        if digest != row["last_verified_hash"] or attributes != history(row).attributes:
            revised = register(
                conn,
                route,
                row["remote_path"],
                row["expected_window"],
                attributes,
                revision=candidate,
                rehash_owner=owner,
            )
            changed += int(revised)
        else:
            result = conn.execute(
                """
                UPDATE control.sftp_observation SET last_rehashed_at=clock_timestamp(),
                    rehash_due_at=clock_timestamp()+%s,claim_owner=NULL,lease_until=NULL
                WHERE candidate_id=%s AND claim_owner=%s AND current_generation
                    AND lease_until>clock_timestamp() AND status IN ('RAW_COMMITTED','DUPLICATE')
            """,
                (timedelta(seconds=route.rehash_seconds), candidate, owner),
            )
            verified += result.rowcount
    return {"verified": verified, "changed": changed}


def check_object(s3, key, size, digest, route):
    response = s3.get_object(Bucket="bronze", Key=key)
    with closing(response["Body"]) as stream:
        actual = fingerprint(stream, size, route.max_bytes + 2**20, route.chunk)
    if actual != digest:
        raise ValueError("La huella del objeto no coincide")


def transfer(conn, sftp, s3, provider, version, route, ref):
    with conn.transaction():
        row = locked(conn, ref)
        if conn.execute(
            "SELECT 1 FROM control.sftp_pending WHERE candidate_id=%s AND attempt_id=%s",
            (ref["candidate"], ref["attempt_id"]),
        ).fetchone():
            return ref
    obs = history(row)
    path = row["remote_path"]
    before = remote(sftp, path)
    if not obs.eligible(route.stability) or before != obs.attributes:
        register(conn, route, path, row["expected_window"], before, revision=ref["candidate"])
        raise ValueError("Se requiere nueva admisión")
    context = RawContext(
        source_id=SOURCE,
        capture_id=ref["candidate"],
        profile_version="1",
        contract_version="2",
        keyset_version=version,
    )
    raw = provider.raw(context)
    batch = ref["candidate"]
    base = (
        f"{BATCH_ROOTS['settlements']}/business_date={row['expected_window']}/"
        f"batch_id={batch}/attempt_id={ref['attempt_id']}/{uuid4().hex}/"
    )
    key = base + "part-00000.tink"
    with TemporaryDirectory() as private:
        encrypted = Path(private) / "stream.tink"
        with sftp.open(path, "rb") as source, encrypted.open("xb") as output:
            original = encrypt_raw_stream(
                source, output, context, raw, expected_size=before.size, max_bytes=route.max_bytes
            )
        after = remote(sftp, path)
        digest, second = reread(sftp, row, route)
        if (
            second != after
            or verify(obs, after, original.sha256, reread=digest, committed=None)
            == Verification.RETRY
        ):
            register(conn, route, path, row["expected_window"], second, revision=batch)
            raise ValueError("Lecturas incompatibles. Candidato descartado")
        size = encrypted.stat().st_size
        with encrypted.open("rb") as data:
            stored = hashlib.file_digest(data, "sha256").digest()
            data.seek(0)
            s3.put_object(Bucket="bronze", Key=key, Body=data, IfNoneMatch="*")
    check_object(s3, key, size, stored, route)
    uri = "s3://bronze/" + key
    manifest = {
        "dataset": "settlements",
        "source_id": SOURCE,
        "capture_id": batch,
        "batch_id": batch,
        "attempt_id": ref["attempt_id"],
        "crypto_profile_version": "1",
        "contract_version": "2",
        "source_format": "csv",
        "stored_format": "tink-streaming-aead",
        "keyset_ref": "settlements_raw",
        "keyset_version": version,
        "aad": json.loads(context.aad()),
        "uri": uri,
        "bytes": size,
        "sha256": stored.hex(),
        "integrity": "VERIFIED",
        "business_date": str(row["expected_window"]),
    }
    encoded = json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode()
    manifest_key = base + "manifest.json"
    manifest_hash = hashlib.sha256(encoded).digest()
    s3.put_object(
        Bucket="bronze",
        Key=manifest_key,
        Body=encoded,
        IfNoneMatch="*",
        ContentType="application/json",
    )
    check_object(s3, manifest_key, len(encoded), manifest_hash, route)
    with conn.transaction():
        locked(conn, ref)
        conn.execute(
            """
            INSERT INTO control.sftp_pending(candidate_id,attempt_id,original_sha256,manifest_uri,
                manifest_sha256,object_uri,object_sha256,object_bytes,keyset_version)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT(candidate_id,attempt_id) DO NOTHING
        """,
            (
                batch,
                ref["attempt_id"],
                digest,
                "s3://bronze/" + manifest_key,
                manifest_hash,
                uri,
                stored,
                size,
                version,
            ),
        )
    return ref


def pending(conn, ref):
    with conn.cursor(row_factory=dict_row) as cur:
        row = cur.execute(
            "SELECT * FROM control.sftp_pending WHERE candidate_id=%s AND attempt_id=%s",
            (ref["candidate"], ref["attempt_id"]),
        ).fetchone()
    if not row:
        raise ValueError("Falta el recibo de captura")
    return row


def publish(conn, route, refs):
    committed = []
    with conn.transaction():
        for ref in refs:
            batch = ref["candidate"]
            existing = conn.execute(
                """
              SELECT publication_id FROM control.data_publication WHERE batch_id=%s
                AND dataset=%s AND status='COMMITTED'
            """,
                (batch, route.dataset),
            ).fetchone()
            if existing:
                committed.append(batch)
                continue
            row = locked(conn, ref)
            if row["dataset_id"] != route.dataset:
                raise ValueError("Reserva de otro dataset")
            saved = pending(conn, ref)
            digest = saved["original_sha256"]
            duplicate = conn.execute(
                """
                SELECT file_id FROM control.file_registry WHERE source_id=%s AND remote_path=%s AND sha256=%s
            """,
                (SOURCE, row["remote_path"], digest),
            ).fetchone()
            if not duplicate:
                _commit(conn, row, saved, ref)
                committed.append(batch)
            conn.execute(
                """
                UPDATE control.sftp_observation SET status=%s, lease_until=NULL,claim_owner=NULL,
                    last_hash=%s,last_verified_hash=%s,last_rehashed_at=clock_timestamp(),
                    rehash_due_at=clock_timestamp()+%s,rehash_scope_until=clock_timestamp()+%s,
                    updated_at=clock_timestamp() WHERE candidate_id=%s
            """,
                (
                    "DUPLICATE" if duplicate else "RAW_COMMITTED",
                    digest,
                    digest,
                    timedelta(seconds=route.rehash_seconds),
                    timedelta(hours=route.lookback),
                    batch,
                ),
            )
            conn.execute(
                "UPDATE control.sftp_signal SET consumed_at=clock_timestamp() WHERE candidate_id=%s",
                (batch,),
            )
    return committed


def _commit(conn, row, saved, ref):
    batch = ref["candidate"]
    file_id = uuid4()
    publication = uuid4()
    identity = hashlib.sha256(
        json.dumps([SOURCE, row["remote_path"], saved["original_sha256"].hex()]).encode()
    ).hexdigest()
    conn.execute(
        """
        INSERT INTO control.data_batch(batch_id,dataset,contract_version,input_identity,processing_version,
            state,attempt_id,manifest_uri,fencing_token,input_count,output_count,rejected_count)
        VALUES (%s,%s,%s,%s,'1','COMMITTED',%s,%s,%s,1,1,0)
    """,
        (
            batch,
            row["dataset_id"],
            "2" if row["dataset_id"] == "settlements" else "1",
            identity,
            ref["attempt_id"],
            saved["manifest_uri"],
            ref["fence"],
        ),
    )
    conn.execute(
        """
        INSERT INTO control.file_registry(file_id,source_id,remote_path,sha256,bytes,batch_id,status)
        VALUES (%s,%s,%s,%s,%s,%s,'RAW_COMMITTED')
    """,
        (file_id, SOURCE, row["remote_path"], saved["original_sha256"], row["size_bytes"], batch),
    )
    if row["dataset_id"] == "settlements":
        conn.execute(
            """
            INSERT INTO control.sftp_capture(capture_id,file_id,object_uri,ciphertext_sha256,ciphertext_bytes,
                profile_version,contract_version,keyset_ref,keyset_version)
            VALUES (%s,%s,%s,%s,%s,'1','2','settlements_raw',%s)
        """,
            (
                batch,
                file_id,
                saved["object_uri"],
                saved["object_sha256"],
                saved["object_bytes"],
                saved["keyset_version"],
            ),
        )
        conn.execute(
            """
            INSERT INTO control.crypto_key_retention(alias,version,reference_type,reference_id)
            VALUES ('settlements_raw',%s,'MANIFEST',%s)
        """,
            (saved["keyset_version"], batch),
        )
        conn.execute(
            """
            INSERT INTO control.crypto_operation(operation_id,case_id,actor,batch_id,capture_id,operation,
                profile_version,alias,version,started_at,finished_at,result,code)
            VALUES (%s,'CRY-SFTP-01','P01',%s,%s,'ENCRYPT_RAW','1','settlements_raw',%s,%s,clock_timestamp(),'SUCCESS','VERIFIED')
        """,
            (uuid4(), batch, batch, saved["keyset_version"], saved["created_at"]),
        )
    conn.execute(
        """
        INSERT INTO control.data_publication(publication_id,dataset,batch_id,target_type,target_ref,manifest_sha256,status)
        VALUES (%s,%s,%s,'BRONZE',%s,%s,'COMMITTED')
    """,
        (publication, row["dataset_id"], batch, saved["manifest_uri"], saved["manifest_sha256"]),
    )
    conn.execute(
        """
        INSERT INTO control.metadata_outbox(event_id,entity_key,event_type,payload)
        VALUES (%s,%s,'BRONZE_COMMITTED',%s)
    """,
        (
            publication,
            row["dataset_id"],
            Jsonb({"batch_id": batch, "manifest_uri": saved["manifest_uri"]}),
        ),
    )
