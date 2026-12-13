"""P02 y P03 conservan el archivo original, sin convertir celdas en Bronze."""

import hashlib
import json
import re
from pathlib import PurePosixPath
from tempfile import TemporaryFile
from uuid import uuid4
from zipfile import ZipFile

from ..bronze_paths import BATCH_ROOTS
from . import protected
from .sftp_control import SOURCE, history, locked, register


def xlsx_integrity(stream, limit):
    with ZipFile(stream) as archive:
        items = archive.infolist()
        names = set(archive.namelist())
        if len(items) > 2048 or len(items) != len(names) or sum(i.file_size for i in items) > limit:
            raise ValueError("Libro supera el presupuesto de descompresión")
        if not {"[Content_Types].xml", "xl/workbook.xml", "xl/worksheets/sheet1.xml"} <= names:
            raise ValueError("Libro XLSX incompleto")
        for item in items:
            path = PurePosixPath(item.filename)
            if (
                item.flag_bits & 1
                or path.is_absolute()
                or ".." in path.parts
                or "\\" in item.filename
                or item.filename.endswith(".bin")
                or "externalLinks" in path.parts
                or item.file_size > max(1, item.compress_size) * 200
            ):
                raise ValueError("Contenido de libro no permitido")
        if archive.testzip() is not None:
            raise ValueError("CRC inválido")


def preserve(conn, sftp, s3, route, ref):
    with conn.transaction():
        row = locked(conn, ref)
        if row["dataset_id"] != route.dataset or route.dataset not in ("fees", "adjustments"):
            raise ValueError("Ruta sin permiso de captura original")
        if conn.execute(
            "SELECT 1 FROM control.sftp_pending WHERE candidate_id=%s AND attempt_id=%s",
            (ref["candidate"], ref["attempt_id"]),
        ).fetchone():
            return ref
    path = row["remote_path"]
    if (
        not re.fullmatch(route.pattern, PurePosixPath(path).name)
        or str(PurePosixPath(path).parent) != route.directory
    ):
        raise ValueError("Archivo fuera del contrato")
    obs = history(row)
    before = protected.remote(sftp, path)
    if before != obs.attributes or not obs.eligible(
        route.stability, allow_empty=route.dataset == "fees"
    ):
        raise ValueError("Archivo inestable")
    ext = path.split(".")[-1]
    batch = ref["candidate"]
    prefix = f"{BATCH_ROOTS[route.dataset]}/business_date={row['expected_window']}/batch_id={batch}/attempt_id={ref['attempt_id']}/{uuid4().hex}/"
    object_key = prefix + "original." + ext
    digest = hashlib.sha256()
    size = 0
    with TemporaryFile() as tmp:
        with sftp.open(path, "rb") as source:
            while block := source.read(route.chunk):
                size += len(block)
                if size > min(route.max_bytes, before.size):
                    raise ValueError("Se excedió el tamaño autorizado")
                digest.update(block)
                tmp.write(block)
        other, after = protected.reread(sftp, row, route)
        if after != before or size != before.size or other != digest.digest():
            register(conn, route, path, row["expected_window"], after, revision=batch)
            raise ValueError("Cambio durante la lectura")
        if ext == "xlsx":
            xlsx_integrity(tmp, route.max_bytes)
        tmp.seek(0)
        s3.put_object(Bucket="bronze", Key=object_key, Body=tmp, IfNoneMatch="*")
    protected.check_object(s3, object_key, size, digest.digest(), route)
    uri = "s3://bronze/" + object_key
    manifest = dict(
        dataset=route.dataset,
        contract_version="1",
        business_date=str(row["expected_window"]),
        capture_id=batch,
        batch_id=batch,
        source_id=SOURCE,
        attempt_id=ref["attempt_id"],
        source_format=ext,
        stored_format=ext,
        bytes=size,
        sha256=digest.hexdigest(),
        uri=uri,
        integrity="VERIFIED",
    )
    body = json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode()
    key = prefix + "manifest.json"
    sha = hashlib.sha256(body).digest()
    s3.put_object(
        Bucket="bronze", Key=key, Body=body, IfNoneMatch="*", ContentType="application/json"
    )
    protected.check_object(s3, key, len(body), sha, route)
    with conn.transaction():
        locked(conn, ref)
        conn.execute(
            """INSERT INTO control.sftp_pending(candidate_id,attempt_id,original_sha256,manifest_uri,
                manifest_sha256,object_uri,object_sha256,object_bytes,keyset_version)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,NULL) ON CONFLICT(candidate_id,attempt_id) DO NOTHING""",
            (
                batch,
                ref["attempt_id"],
                digest.digest(),
                "s3://bronze/" + key,
                sha,
                uri,
                digest.digest(),
                size,
            ),
        )
    return ref
