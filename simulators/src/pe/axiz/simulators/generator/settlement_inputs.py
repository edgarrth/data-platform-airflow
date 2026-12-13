"""Comisiones y ajustes sintéticos con identificadores compartidos con el CSV."""

import io
import re
from datetime import UTC, datetime
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo

HEADERS = (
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
)


def workbook(model):
    from openpyxl import Workbook

    book = Workbook()
    book.properties.created = datetime(2026, 1, 1, tzinfo=UTC)
    sheet = book.active
    sheet.title = "adjustments"
    sheet.append(HEADERS)
    for index, (_, payment) in enumerate(model.events(), 1):
        if not payment or payment["status"] != "CAPTURED":
            continue
        for suffix, amount, inclusion in (
            ("A", "1.25", "INCLUDED"),
            ("B", "-1.25", "INCLUDED"),
            ("C", "0.15", "POST_SETTLEMENT"),
        ):
            sheet.append(
                [
                    f"ADJ-{index:08}-{suffix}",
                    f"SET-{index:08}",
                    payment["transaction_id"],
                    payment["merchant_id"],
                    payment["currency"],
                    amount,
                    "CORRECTION",
                    payment["business_date"],
                    inclusion,
                    1,
                ]
            )
        break
    raw = io.BytesIO()
    book.save(raw)
    # Las marcas de tiempo ZIP y la propiedad modified no forman parte del escenario.
    fixed = io.BytesIO()
    with ZipFile(raw) as src, ZipFile(fixed, "w") as out:
        for path in sorted(src.namelist()):
            data = src.read(path)
            if path == "docProps/core.xml":
                data = re.sub(
                    rb"(?<=Z</dcterms:created>).*",
                    lambda m: re.sub(
                        rb"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ", b"2026-01-01T00:00:00Z", m.group()
                    ),
                    data,
                )
            out.writestr(ZipInfo(path, (2026, 1, 1, 0, 0, 0)), data, compress_type=ZIP_DEFLATED)
    return fixed.getvalue()


def supplements(model):
    rows = ["fee_id,merchant_id,rate,effective_date"]
    for i in range(1, model.counts["merchants"] + 1):
        rows.append(f"FEE-{i:05},MER-{i:05},0.0200,{model.start}")
    suffix = f"{model.start:%Y%m%d}_{model.identity[:10]}"
    yield f"fees_{suffix}.csv", ("\r\n".join(rows) + "\r\n").encode()
    yield f"adjustments_{suffix}.xlsx", workbook(model)
