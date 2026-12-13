"""Autoridad CDC, referencias según snapshot y validación de pagos y disputas."""

import base64
from datetime import date, datetime
from decimal import Decimal, InvalidOperation

from pyspark.sql import functions as F

from . import sources


def read(spark, inputs, name):
    if name not in {
        "customers",
        "cards",
        "merchants",
        "payments",
        "authorizations",
        "terminals",
        "fx_rates",
    }:
        raise ValueError("Tabla no admitida")
    snapshot = int(inputs["snapshots"][name])
    return spark.sql(f"SELECT * FROM lake.silver.{name} VERSION AS OF {snapshot}")


def latest(rows, key):
    seen = {}
    for row in rows:
        identity = row[key]
        version = row["source_version"]
        prior = seen.get(identity)
        if not identity or version < 1:
            raise ValueError("Identidad no válida")
        if prior and prior["source_version"] == version and row != prior and not row.get("deleted"):
            raise ValueError("Revisión contradictoria")
        if (
            not prior
            or version > prior["source_version"]
            or (version == prior["source_version"] and row.get("deleted"))
        ):
            seen[identity] = row
    return [r for r in seen.values() if not r.get("deleted")]


def amount(value):
    if hasattr(value, "to_decimal"):
        result = value.to_decimal()
    else:
        try:
            result = Decimal(value)
        except InvalidOperation:
            result = Decimal(
                int.from_bytes(base64.b64decode(value, validate=True), signed=True)
            ).scaleb(-2)
    if not result.is_finite() or result <= 0 or result != result.quantize(Decimal("0.01")):
        raise ValueError("Importe no admitido")
    return result


def authorizations(spark, db, s3, inputs):
    rows = latest(sources.changes(db, s3, inputs, "authorizations"), "authorization_id")
    for item in rows:
        item["amount"] = amount(item["amount"])
        if item["currency"] not in ("PEN", "USD") or item["status"] not in ("APPROVED", "DECLINED"):
            raise ValueError("Contrato de autorización no válido")
        item["occurred_at"] = datetime.fromisoformat(item["occurred_at"])
    df = spark.createDataFrame(
        rows,
        "authorization_id string,card_id string,merchant_id string,amount decimal(18,2),currency string,status string,occurred_at timestamp,source_version bigint",
    )
    cards = read(spark, inputs, "cards").where("is_current").select("card_id", "customer_id")
    merchants = read(spark, inputs, "merchants").where("is_current").select("merchant_id")
    joined = df.join(cards, "card_id").join(merchants, "merchant_id")
    if joined.count() != len(rows):
        raise ValueError("Faltan referencias de tarjeta o comercio")
    return {"authorizations": (joined, "authorization_id")}


def payments(spark, db, s3, inputs):
    data = latest(sources.changes(db, s3, inputs, "payments"), "transaction_id")
    for row in data:
        row.update(
            amount=amount(row["amount"]),
            business_date=date.fromisoformat(row["business_date"]),
            occurred_at=datetime.fromisoformat(row["occurred_at"]),
        )
        if row["schema_version"] != 1 or row["status"] not in ("CAPTURED", "REVERSED", "FAILED"):
            raise ValueError("Pago incompatible")
    df = spark.createDataFrame(
        data,
        "event_id string,transaction_id string,authorization_id string,card_id string,merchant_id string,amount decimal(18,2),currency string,status string,business_date date,occurred_at timestamp,source_version bigint",
    )
    auth = (
        read(spark, inputs, "authorizations")
        .where("status='APPROVED'")
        .select(
            "authorization_id",
            "card_id",
            "customer_id",
            "merchant_id",
            "currency",
            F.col("amount").alias("authorized_amount"),
            F.col("occurred_at").alias("approved_at"),
        )
    )
    joined = df.join(auth, ["authorization_id", "card_id", "merchant_id", "currency"])
    if joined.where("occurred_at>=approved_at").count() != len(data) or joined.select(
        "event_id"
    ).distinct().count() != len(data):
        raise ValueError("Pago sin referencia válida o evento repetido")
    if (
        joined.where("status='CAPTURED'")
        .groupBy("authorization_id", "authorized_amount")
        .sum("amount")
        .where(F.col("sum(amount)") > F.col("authorized_amount"))
        .take(1)
    ):
        raise ValueError("Capturas superiores a la autorización")
    return {"payments": (joined, "transaction_id")}


def disputes(spark, db, s3, inputs):
    data = latest(sources.changes(db, s3, inputs, "disputes"), "_id")
    for row in data:
        row.update(
            dispute_id=str(row["_id"]),
            amount=amount(row["amount"]),
            reason=row["details"]["reason"],
        )
    df = spark.createDataFrame(
        data,
        "dispute_id string,transaction_id string,amount decimal(18,2),currency string,status string,reason string,updated_at timestamp,source_version bigint",
    )
    payments = (
        read(spark, inputs, "payments")
        .where("status='CAPTURED'")
        .select("transaction_id", "currency", "merchant_id", F.col("amount").alias("captured"))
    )
    joined = df.join(payments, ["transaction_id", "currency"])
    if joined.where("amount<=captured").count() != len(data):
        raise ValueError("Disputa sin captura correspondiente")
    return {"disputes": (joined, "dispute_id")}
