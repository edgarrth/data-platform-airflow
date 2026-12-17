"""Depositar variantes del seed sintético con la identidad del proveedor SFTP."""

import base64
import csv
import hashlib
import io
import json
import os
import re
import sys
from contextlib import suppress
from datetime import date, timedelta
from decimal import Decimal
from uuid import uuid4

import paramiko
from pe.axiz.simulators.generator.baseline import Baseline

from infrastructure.init.runtime import PRIVATE, secret

DIMENSIONS = ("accuracy", "completeness", "consistency", "validity", "timeliness", "uniqueness")


def revised(content, variant, sequence):
    reader = csv.DictReader(io.StringIO(content.decode()))
    rows = list(reader)
    if len(rows) < 20:
        raise ValueError("Se requieren veinte liquidaciones sintéticas")
    if variant in ("accuracy", "multiple_defects"):
        for column in ("gross_amount", "net_amount"):
            rows[0][column] = str(Decimal(rows[0][column]) + Decimal("1.00"))
    if variant == "completeness":
        rows[1]["beneficiary_account_ref"] = ""
        rows.pop()
    if variant == "consistency":
        rows[1]["net_amount"] = str(Decimal(rows[1]["net_amount"]) + Decimal("1.00"))
    if variant in ("validity", "multiple_defects"):
        rows[2]["beneficiary_account_ref"] = "INVALID"
    if variant == "timeliness":
        rows[0]["business_date"] = str(
            date.fromisoformat(rows[0]["business_date"]) - timedelta(days=1)
        )
    if variant == "uniqueness":
        rows.append(
            {**rows[0], "net_amount": str(Decimal(rows[0]["net_amount"]) + Decimal("1.00"))}
        )
    if variant == "identical_duplicate":
        rows.append(rows[0].copy())
    # Una corrección debe ser otro depósito aunque recupere todos los valores del baseline.
    shift = sequence % len(rows)
    rows = rows[shift:] + rows[:shift]
    output = io.StringIO(newline="")
    writer = csv.DictWriter(output, fieldnames=reader.fieldnames)
    writer.writeheader()
    writer.writerows(rows)
    return output.getvalue().encode()


def main():
    variant, sequence = sys.argv[1:]
    model = Baseline(
        int(os.getenv("SEED", "42")),
        os.getenv("DATA_SCALE", "tiny"),
        date.fromisoformat(os.getenv("BUSINESS_START_DATE", "2026-01-01")),
        int(os.getenv("BUSINESS_DAYS", "30")),
        os.getenv("SCENARIO", "baseline"),
    )
    name, original = next(iter(model.files()))
    baseline_sha = hashlib.sha256(original).hexdigest()
    if variant in {"late_plan", "late_begin", "late_finish"}:
        if not re.fullmatch(r"[a-f0-9]{16}", sequence):
            raise ValueError("Identificador del archivo tardío inválido")
        name = "_".join(name.split("_")[:2]) + f"_late-{sequence}.csv"
    if variant == "late_plan":
        print(json.dumps({"file": name, "sha256": baseline_sha, "seed": model.identity}))
        return
    key = paramiko.Ed25519Key(data=base64.b64decode(secret("host_public").split()[1]))
    with paramiko.SSHClient() as client:
        client.get_host_keys().add("[sftp]:2222", key.get_name(), key)
        client.connect(
            "sftp",
            port=2222,
            username="depositor",
            key_filename=str(PRIVATE / "depositor_key"),
            allow_agent=False,
            look_for_keys=False,
            timeout=10,
            auth_timeout=10,
        )
        with client.open_sftp() as sftp:
            sftp.get_channel().settimeout(15)
            if variant in {"late_begin", "late_finish"}:
                cut = original.index(b"\n") + 1
                if variant == "late_begin":
                    body = original[:cut]
                    with sftp.open(name, "wxb") as upload:
                        upload.write(body)
                else:
                    with sftp.open(name, "rb") as previous:
                        if previous.read(cut + 1) != original[:cut]:
                            raise ValueError("Cambió el fragmento de la entrega tardía")
                    with sftp.open(name, "ab") as upload:
                        upload.write(original[cut:])
                    body = original
            elif variant == "baseline":
                with sftp.open(name, "rb") as current:
                    if hashlib.sha256(current.read()).hexdigest() != baseline_sha:
                        raise ValueError("El baseline SFTP difiere de la semilla")
                body = original
            else:
                if variant not in (
                    *DIMENSIONS,
                    "multiple_defects",
                    "identical_duplicate",
                    "recovery",
                ):
                    raise ValueError("Variante de liquidación desconocida")
                body = revised(original, variant, int(sequence))
                staged = ".trial-" + uuid4().hex + ".part"
                try:
                    with sftp.open(staged, "wb") as upload:
                        upload.write(body)
                    sftp.posix_rename(staged, name)
                except Exception:
                    with suppress(FileNotFoundError):
                        sftp.remove(staged)
                    raise
    print(
        json.dumps(
            {"file": name, "sha256": hashlib.sha256(body).hexdigest(), "seed": model.identity}
        )
    )


if __name__ == "__main__":
    main()
