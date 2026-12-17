"""Autoridad CDC, referencias según snapshot y validación de pagos y disputas."""

from zoneinfo import ZoneInfo

from pyspark.sql import functions as F

from ..python.processing.conformance import (
    Rejection,
    calendar_day,
    currency,
    latest,
    money,
    token,
    utc,
)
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


def authorizations(spark, db, s3, inputs):
    rows = latest(sources.changes(db, s3, inputs, "authorizations"), "authorization_id")
    for item in rows:
        item["amount"] = money(item["amount"], item, binary=item.get("_decimal_binary", False))
        item["currency"] = currency(item)
        item["status"] = token(item["status"])
        if item["currency"] not in ("PEN", "USD") or item["status"] not in ("APPROVED", "DECLINED"):
            raise Rejection("INVALID_AUTHORIZATION", item)
        item["occurred_at"] = utc(item["occurred_at"], item)
    df = spark.createDataFrame(
        rows,
        "authorization_id string,card_id string,merchant_id string,amount decimal(18,2),currency string,status string,occurred_at timestamp,source_version bigint",
    )
    cards = read(spark, inputs, "cards").select(
        "card_id",
        "customer_id",
        F.col("valid_from").alias("start_card"),
        F.col("valid_to").alias("end_card"),
    )
    merchants = (
        read(spark, inputs, "merchants")
        .where("NOT deleted")
        .select("merchant_id", "valid_from", "valid_to")
    )
    joined = (
        df.join(cards, "card_id")
        .join(merchants, "merchant_id")
        .where(
            "occurred_at>=start_card AND (end_card IS NULL OR occurred_at<end_card) AND occurred_at>=valid_from AND (valid_to IS NULL OR occurred_at<valid_to)"
        )
        .drop("valid_from", "valid_to", "start_card", "end_card")
    )
    if joined.count() != len(rows) or joined.select("authorization_id").distinct().count() != len(
        rows
    ):
        raise Rejection("AUTHORIZATION_REFERENCE", {})
    return {"authorizations": (joined, "authorization_id")}


def payments(spark, db, s3, inputs):
    data = latest(sources.changes(db, s3, inputs, "payments"), "transaction_id")
    for row in data:
        row.update(
            amount=money(row["amount"], row),
            currency=currency(row),
            status=token(row["status"]),
            business_date=calendar_day(row),
            occurred_at=utc(row["occurred_at"], row),
        )
        if row["occurred_at"].astimezone(ZoneInfo("America/Lima")).date() != row["business_date"]:
            raise Rejection("BUSINESS_DATE_MISMATCH", row)
        if row["schema_version"] != 1 or row["status"] not in ("CAPTURED", "REVERSED", "FAILED"):
            raise Rejection("INVALID_PAYMENT", row)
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
    rates = read(spark, inputs, "fx_rates").where("target_currency='PEN' AND rate>0")
    if rates.groupBy("currency", "business_date").count().where("count>1").take(1) or df.join(
        rates, ["currency", "business_date"], "left_anti"
    ).take(1):
        raise Rejection("FX_CARDINALITY", {})
    joined = df.join(auth, ["authorization_id", "card_id", "merchant_id", "currency"])
    if joined.where("occurred_at>=approved_at").count() != len(data) or joined.select(
        "event_id"
    ).distinct().count() != len(data):
        raise Rejection("PAYMENT_REFERENCE", {})
    if (
        joined.where("status='CAPTURED'")
        .groupBy("authorization_id", "authorized_amount")
        .sum("amount")
        .where(F.col("sum(amount)") > F.col("authorized_amount"))
        .take(1)
    ):
        raise Rejection("OVER_CAPTURE", {})
    return {"payments": (joined, "transaction_id")}


def disputes(spark, db, s3, inputs):
    data = latest(sources.changes(db, s3, inputs, "disputes"), "_id")
    for row in data:
        row.update(
            dispute_id=str(row["_id"]),
            amount=money(row["amount"], row),
            currency=currency(row),
            status=token(row["status"]),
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
