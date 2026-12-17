"""P11 recibe sólo manifiestos confirmados y asocia el corte de pagos declarado."""

import csv
import io
import json
import os
from collections import defaultdict
from dataclasses import asdict
from datetime import date
from decimal import Decimal
from pathlib import Path

from openpyxl import load_workbook
from pe.axiz.data_engineering.security.crypto.keysets import KeyProvider

from ..python.ingestion.original import xlsx_integrity
from ..python.processing import ledger
from ..python.processing.conformance import latest, signed_money
from ..python.processing.quality import Link, Reference
from . import facts, sources
from . import settlements_silver as job


def originals(s3, publications, name):
    for ref in publications[name]:
        manifest = json.loads(sources.read(s3, ref))
        if (
            manifest["dataset"] != name
            or ref["batch"] != manifest["batch_id"]
            or manifest["contract_version"] != "1"
        ):
            raise ValueError("Manifest de archivo no válido")
        yield manifest["stored_format"], sources.read(s3, manifest, 64 * 2**20)


def read_fees(s3, pubs):
    for ext, data in originals(s3, pubs, "fees"):
        if not data:
            continue
        items = (
            csv.DictReader(io.StringIO(data.decode("utf-8-sig")))
            if ext == "csv"
            else json.loads(data)
        )
        for item in items:
            rate = Decimal(item["rate"])
            if (
                not rate.is_finite()
                or not 0 <= rate <= 1
                or rate.quantize(Decimal("0.00000001")) != rate
            ):
                raise ValueError("Tasa fuera de rango")
            yield (
                item["fee_id"],
                item["merchant_id"],
                rate,
                date.fromisoformat(item["effective_date"]),
            )


def read_adjustments(s3, pubs):
    for ext, data in originals(s3, pubs, "adjustments"):
        if ext != "xlsx":
            raise ValueError("Formato de ajustes incompatible")
        stream = io.BytesIO(data)
        xlsx_integrity(stream, 64 * 2**20)
        book = load_workbook(stream, read_only=True, keep_links=False)
        try:
            worksheet = book["adjustments"]
            if worksheet.max_column != 10 or worksheet.max_row > 100001:
                raise ValueError("Libro fuera de límites")
            rows = worksheet.iter_rows()
            header = [cell.value for cell in next(rows)]
            if header != [
                "adjustment_id",
                "settlement_id",
                "transaction_id",
                "merchant_id",
                "currency",
                "amount",
                "reason",
                "date",
                "settlement_inclusion",
                "source_version",
            ]:
                raise ValueError("Cabecera de ajustes incompatible")
            for cells in rows:
                if any(cell.data_type in ("f", "e") for cell in cells):
                    raise ValueError("Fórmula o error en ajustes")
                item = dict(zip(header, [cell.value for cell in cells], strict=True))
                item["amount"] = signed_money(item)
                date.fromisoformat(item["date"])
                item["source_version"] = int(item["source_version"])
                yield item
        finally:
            book.close()


def process(spark, db, s3, inputs, plan, revision):
    pubs = inputs["publications"]
    payments = facts.read(spark, inputs, "payments").where("status='CAPTURED'")
    fees = list(read_fees(s3, pubs))
    adjustments = latest(read_adjustments(s3, pubs), "adjustment_id")
    included = defaultdict(Decimal)
    for entry in adjustments:
        if entry["settlement_inclusion"] == "INCLUDED":
            included[entry["settlement_id"]] += entry["amount"]
    data = db.execute("SELECT counts,oracle FROM control.seed_manifest").fetchone()
    counts, seed = data
    oracles = defaultdict(dict)
    links = defaultdict(dict)
    for payment in payments.select(
        "transaction_id", "business_date", "amount", "currency"
    ).toLocalIterator():
        number = int(payment.transaction_id.removeprefix("TX-"))
        group = (number - 1) * counts["files"] // counts["authorizations"]
        identity = f"SET-{number:08}"
        fee = (payment.amount * Decimal("0.02")).quantize(Decimal("0.01"))
        oracles[group][identity] = Reference(
            payment.amount,
            fee,
            payment.amount - fee + included[identity],
            payment.currency,
            payment.business_date,
        )
        links[group][identity] = [
            Link(payment.transaction_id, payment.currency, included[identity])
        ]
    if sum(map(len, oracles.values())) != seed["captures"]:
        raise ValueError("Cobertura de capturas incompatible con el oráculo")
    keys = db.execute(
        "SELECT alias,version,sha256,status FROM control.crypto_key_registry"
    ).fetchall()
    provider = KeyProvider(
        {purpose: Path("/run/secrets/crypto") / purpose for purpose in ("raw", "field")},
        {(alias, ver): sha for alias, ver, sha, _ in keys},
    )
    (active,) = [
        v for alias, v, _, status in keys if alias == "settlements_field" and status == "ACTIVE"
    ]
    rules = (
        Path(os.environ.get("EDEP_QUALITY", "/opt/edep/quality"))
        / "dimensions/settlements_six.yaml"
    )
    records = []
    seen = set()
    for ref in pubs["settlements"]:
        manifest = json.loads(sources.read(s3, ref))
        raw = db.execute(
            "SELECT remote_path,sha256 FROM control.file_registry WHERE batch_id=%s",
            (ref["batch"],),
        ).fetchone()
        path = Path(raw[0])
        if manifest["capture_id"] != ref["batch"] or path.name not in seed["sftp"]:
            raise ValueError("La captura no coincide con el oráculo de la fuente")
        previous = ref.get("previous_quality_plan")
        variant = ref.get("variant", "baseline")
        if previous:
            approved = db.execute(
                """SELECT variant FROM control.settlement_source_revision
                   WHERE capture_id=%s AND previous_quality_plan_id=%s""",
                (ref["batch"], previous),
            ).fetchone()
            if approved != (variant,):
                raise ValueError("Revisión de origen sin aprobación")
        elif seed["sftp"][path.name] != raw[1].hex():
            raise ValueError("La captura no coincide con el oráculo de la fuente")
        group = int(path.stem.rsplit("-", 1)[-1])
        if group in seen or group not in oracles:
            raise ValueError("Partición de liquidaciones no admitida")
        seen.add(group)
        evaluation, status, rows = ledger.check(
            db,
            s3,
            ref["batch"],
            provider,
            active,
            rules,
            oracles[group],
            links[group],
            variant=variant,
            previous=previous,
            run_id=str(plan),
            code_version="0.1.0",
            max_bytes=64 * 2**20,
            dag_id="settlements_silver",
        )
        db.execute(
            """INSERT INTO control.silver_quality_plan(silver_plan_id,batch_id,quality_plan_id)
            VALUES (%s,%s,%s) ON CONFLICT DO NOTHING""",
            (plan, ref["batch"], evaluation),
        )
        if not db.execute(
            """SELECT 1 FROM control.silver_quality_plan
            WHERE silver_plan_id=%s AND batch_id=%s AND quality_plan_id=%s""",
            (plan, ref["batch"], evaluation),
        ).fetchone():
            raise ValueError("Plan de calidad sustituido")
        if status != "APPROVED":
            raise ValueError("P11 bloqueado por calidad")
        records.extend(map(asdict, rows))
    if set(oracles) != seen:
        raise ValueError("Faltan archivos del corte de pagos")
    frame = job.conform(
        spark,
        spark.createDataFrame(records, job.PROTECTED_SCHEMA),
        payments.select("transaction_id", "merchant_id", "amount", "currency"),
        spark.createDataFrame(fees, job.FEES),
        spark.createDataFrame(adjustments, job.ADJUSTMENTS),
    ).cache()
    try:
        return job.merge(spark, frame, len(records), revision)
    finally:
        frame.unpersist()
