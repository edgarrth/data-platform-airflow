"""P17. Entrega por revisión con hash comprobado y recuperación tras el rename."""

import base64
import csv
import gzip
import hashlib
import io
import re
import stat
from contextlib import closing, contextmanager
from pathlib import Path
from tempfile import SpooledTemporaryFile
from uuid import uuid4

import paramiko
import psycopg
from botocore.exceptions import ClientError

from ...spark.runtime import control, storage

ROOT = Path("/run/secrets")
FIELDS = (
    "settlement_id",
    "business_date",
    "merchant_id",
    "currency",
    "gross_amount",
    "fee",
    "adjustment_total",
    "net_current",
    "beneficiary_account_masked",
)


class Conflict(ValueError):
    """Otra entrega ocupa la ruta reservada."""


def reader():
    return psycopg.connect(
        host="postgres-platform",
        dbname="warehouse",
        user="delivery_reader",
        password=(ROOT / "delivery_reader").read_text().strip(),
        connect_timeout=8,
        autocommit=True,
    )


@contextmanager
def outbound():
    algo, data, *_ = (ROOT / "host_public").read_text().split()
    if algo != "ssh-ed25519":
        raise ValueError("Clave de servidor no permitida")
    with paramiko.SSHClient() as client:
        client.get_host_keys().add(
            "[sftp]:2222", algo, paramiko.Ed25519Key(data=base64.b64decode(data))
        )
        client.connect(
            "sftp",
            port=2222,
            username="exporter",
            key_filename=str(ROOT / "exporter_key"),
            look_for_keys=False,
            allow_agent=False,
            timeout=8,
            auth_timeout=8,
            banner_timeout=10,
        )
        with client.open_sftp() as sftp:
            sftp.get_channel().settimeout(30)
            yield sftp


def obligations(db, target):
    rows = target.execute("""SELECT publication_id,target_id,contract_version,scenario,dataset,window_start,window_end,revision
     FROM delivery.obligation ORDER BY target_id,scenario,dataset,window_start,window_end,revision""").fetchall()
    with db.transaction():
        for row in rows:
            db.execute(
                """INSERT INTO control.release_delivery(publication_id,target_id,contract_version)
            VALUES(%s,%s,%s) ON CONFLICT DO NOTHING""",
                row[:3],
            )
    return rows


def pending(db, rows, *, conflicts=None):
    states = {
        (a, b): s
        for a, b, s in db.execute(
            "SELECT publication_id,target_id,state FROM control.delivery_registry"
        )
    }
    seen = set()
    for row in rows:
        series = (row[1], *row[3:7])
        if series in seen:
            continue
        state = states.get(row[:2])
        if state != "DELIVERED":
            seen.add(series)
            if state == "CONFLICT":
                if conflicts is not None:
                    conflicts.add(row[:2])
                continue
            yield row


def encode(rows, output):
    count = 0
    with (
        gzip.GzipFile(fileobj=output, filename="", mode="wb", mtime=0, compresslevel=6) as gz,
        io.TextIOWrapper(gz, encoding="utf-8", newline="") as text,
    ):
        writer = csv.writer(text, lineterminator="\n")
        writer.writerow(FIELDS)
        for row in rows:
            if (
                len(row) != len(FIELDS)
                or row[-1] != "SYN-ACCT-********"
                or row[4] - row[5] + row[6] != row[7]
                or any(
                    str(row[i]).startswith(("=", "+", "-", "@", "\t", "\r", "\n"))
                    for i in (0, 2, 3)
                )
            ):
                raise ValueError("Contrato de exportación inválido")
            writer.writerow(row)
            count += 1
    if not count:
        raise ValueError("Ventana vacía")
    return count


def checksum(stream):
    h = hashlib.sha256()
    for piece in iter(lambda: stream.read(262144), b""):
        h.update(piece)
    return h.digest()


def prepare(db, target, s3, row):
    pub, dest, contract, scenario, dataset, start, end, revision = row
    if (
        not re.fullmatch(r"[a-z][a-z0-9_]{0,31}", dest)
        or contract != "1"
        or dataset != "settlements"
        or not re.fullmatch(r"[a-z0-9_-]{1,48}", scenario)
    ):
        raise ValueError("Receptor o contrato no configurado")
    previous = db.execute(
        """SELECT artifact,remote_path,size_bytes,checksum,row_count,fencing_token FROM control.delivery_registry
        WHERE publication_id=%s AND target_id=%s AND state='PREPARED'""",
        row[:2],
    ).fetchone()
    if previous:
        return previous
    name = f"{scenario}_{dataset}_{start}_{end}_r{revision:06d}_{pub}.csv.gz"
    with SpooledTemporaryFile(max_size=4 * 1024 * 1024) as buf:
        with target.transaction(), target.cursor(name="export_rows") as cur:
            cur.execute(
                """SELECT settlement_id,business_date,merchant_id,currency,gross_amount,fee,adjustment_total,net_current,beneficiary_account_masked
                FROM delivery.settlements WHERE publication_id=%s AND target_id=%s ORDER BY settlement_id""",
                row[:2],
            )
            count = encode(cur, buf)
        size = buf.tell()
        buf.seek(0)
        sha = checksum(buf)
        key = f"delivery/{dest}/{sha.hex()}/{name}"
        buf.seek(0)
        try:
            s3.put_object(Bucket="artifacts", Key=key, Body=buf, IfNoneMatch="*")
        except ClientError as exc:
            if exc.response["ResponseMetadata"]["HTTPStatusCode"] != 412:
                raise
    folder = "/outbound" if dest == "sftp_out" else "/outbound/" + dest
    receipt = (key, folder + "/" + name, size, sha, count)
    db.execute(
        """INSERT INTO control.delivery_registry(publication_id,target_id,artifact,remote_path,size_bytes,checksum,row_count)
      VALUES(%s,%s,%s,%s,%s,%s,%s)""",
        (*row[:2], *receipt),
    )
    return (*receipt, 0)


def matches(sftp, path, size, sha):
    try:
        info = sftp.lstat(path)
    except FileNotFoundError:
        return False
    if info.st_size != size:
        raise Conflict("Tamaño remoto incompatible")
    with sftp.open(path, "rb") as stream:
        if checksum(stream) != sha:
            raise Conflict("Hash remoto incompatible")
    return True


def ensure_directory(sftp, directory):
    try:
        info = sftp.lstat(directory)
    except FileNotFoundError:
        sftp.mkdir(directory, mode=0o700)
        info = sftp.lstat(directory)
    if not stat.S_ISDIR(info.st_mode):
        raise Conflict("Directorio de recepción incompatible")


def transfer(s3, sftp, receipt):
    key, path, size, sha, _ = receipt
    if matches(sftp, path, size, sha):
        return "RECOVERED"
    temp = path + "." + uuid4().hex + ".part"
    with (
        closing(s3.get_object(Bucket="artifacts", Key=key)["Body"]) as stream,
        sftp.open(temp, "wx") as out,
    ):
        out.set_pipelined(True)
        h = hashlib.sha256()
        for piece in iter(lambda: stream.read(262144), b""):
            h.update(piece)
            out.write(piece)
        if h.digest() != sha:
            raise Conflict("Artefacto modificado")
    if not matches(sftp, temp, size, sha):
        raise FileNotFoundError(temp)
    sftp.rename(temp, path)
    if not matches(sftp, path, size, sha):
        raise FileNotFoundError(path)
    return "VERIFIED"


def deliver():
    completed = 0
    with control() as db, reader() as target, closing(storage()) as s3:
        db.execute("SELECT pg_advisory_lock(hashtextextended('edep.delivery',0))")
        rows = obligations(db, target)
        conflicts = set()
        while row := next(pending(db, rows, conflicts=conflicts), None):
            receipt = prepare(db, target, s3, row)
            try:
                with outbound() as sftp:
                    if row[1] != "sftp_out":
                        ensure_directory(sftp, "/outbound/" + row[1])
                    result = transfer(s3, sftp, receipt[:5])
            except Conflict:
                conflict = db.execute(
                    """UPDATE control.delivery_registry SET state='CONFLICT'
                    WHERE publication_id=%s AND target_id=%s AND checksum=%s AND fencing_token=%s AND state='PREPARED'""",
                    (*row[:2], receipt[3], receipt[5]),
                )
                if conflict.rowcount != 1:
                    raise ValueError("La obligación cambió al registrar el conflicto") from None
                continue
            confirmed = db.execute(
                """UPDATE control.delivery_registry SET state='DELIVERED',acknowledged_at=clock_timestamp()
                WHERE publication_id=%s AND target_id=%s AND checksum=%s AND fencing_token=%s AND state='PREPARED'""",
                (*row[:2], receipt[3], receipt[5]),
            )
            if confirmed.rowcount != 1:
                raise ValueError("No se confirmó la entrega preparada")
            print("SFTP", result, row[0], receipt[4], receipt[3].hex())
            completed += 1
        if conflicts:
            raise Conflict(f"Quedaron {len(conflicts)} revisiones en conflicto")
    return completed
