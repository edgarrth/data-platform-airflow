"""Operaciones G0 de Spark en una JVM exclusiva para cada formato."""

import hashlib
import json
import os
import sys
from decimal import Decimal
from pathlib import Path

from pyspark.sql import SparkSession

from scripts.evidence import ROOT
from scripts.lakehouse.catalog import CATALOG, OAUTH, REGION, SCOPE, STORAGE, token

DELTA = "s3a://format-lab/delta/payments"
PARQUET = "s3a://format-lab/parquet/payments"
TABLE = "lake.lab.payments"
BASE = [("p1", Decimal("10.25"), 1), ("p2", Decimal("55.00"), 1)]
FINAL = [("p1", Decimal("11.25"), 2), ("p3", Decimal("5.75"), 1)]
COLUMNS = "transaction_id STRING, amount DECIMAL(18,2), source_version BIGINT"


def session(kind: str, folder: Path) -> SparkSession:
    credentials = json.loads((folder / "storage.json").read_text())["writer"]
    settings = {
        "spark.ui.enabled": "false",
        "spark.ui.showConsoleProgress": "false",
        "spark.sql.shuffle.partitions": "2",
        "spark.sql.session.timeZone": "UTC",
        "spark.driver.memory": "1g",
        "spark.driver.bindAddress": "127.0.0.1",
        "spark.sql.warehouse.dir": (folder / "warehouse").as_uri(),
        "spark.redaction.regex": "(?i)secret|password|token|access[.]?key|credential",
    }
    if kind == "iceberg":
        principal = json.loads((folder / "clients.json").read_text())["spark_writer"]
        settings["spark.sql.extensions"] = (
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
        )
        settings["spark.sql.catalog.lake"] = "org.apache.iceberg.spark.SparkCatalog"
        options = {
            "type": "rest",
            "uri": CATALOG,
            "warehouse": "edep",
            "token": token(principal),
            "scope": SCOPE,
            "oauth2-server-uri": OAUTH,
            "header.Polaris-Realm": "POLARIS",
            "io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
            "client.region": REGION,
            "s3.endpoint": STORAGE,
            "s3.path-style-access": "true",
            "s3.access-key-id": credentials["AccessKeyId"],
            "s3.secret-access-key": credentials["SecretAccessKey"],
            "s3.session-token": credentials["SessionToken"],
        }
        settings.update({"spark.sql.catalog.lake." + k: v for k, v in options.items()})
    elif kind == "delta":
        settings["spark.databricks.delta.snapshotPartitions"] = "2"
        settings["spark.sql.extensions"] = "io.delta.sql.DeltaSparkSessionExtension"
        settings["spark.sql.catalog.spark_catalog"] = (
            "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        options = {
            "endpoint": STORAGE,
            "endpoint.region": REGION,
            "path.style.access": "true",
            "connection.ssl.enabled": "false",
            "aws.credentials.provider": "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider",
            "access.key": credentials["AccessKeyId"],
            "secret.key": credentials["SecretAccessKey"],
            "session.token": credentials["SessionToken"],
        }
        settings.update({"spark.hadoop.fs.s3a." + k: v for k, v in options.items()})
    else:
        raise ValueError("Formato de sesión desconocido")
    jars = [
        ROOT / "artifacts/jars" / line.split()[1]
        for line in (ROOT / "infrastructure/jars.lock").read_text().splitlines()
        if line.startswith(kind + " ")
    ]
    settings["spark.jars"] = ",".join(jar.as_uri() for jar in jars)
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("edep-g0-" + kind)
        .config(map=settings)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    if spark.version != "4.1.4":
        raise ValueError("Versión de Spark distinta de la ensayada")
    return spark


def verify(rows, expected):
    actual = sorted(tuple(row) for row in rows)
    if actual != expected or any(not isinstance(r[1], Decimal) for r in actual):
        raise ValueError("El motor cambió el contenido, tipo o cardinalidad")
    payload = json.dumps(actual, default=str, separators=(",", ":"))
    return hashlib.sha256(payload.encode()).hexdigest()


def run(spark: SparkSession, kind: str, action: str) -> dict:
    sql = spark.sql
    iceberg = kind == "iceberg"
    table = TABLE if iceberg else f"delta.`{DELTA}`"
    projection = "transaction_id, amount, source_version"

    def version() -> int:
        if iceberg:
            return sql(
                f"SELECT snapshot_id FROM {table}.history ORDER BY made_current_at DESC LIMIT 1"
            ).first()[0]
        return sql(f"DESCRIBE HISTORY {table} LIMIT 1").first()["version"]

    if action == "read":
        for name in ("pyappend", "duckappend"):
            verify(sql(f"SELECT {projection} FROM lake.lab.{name}").collect(), BASE)
        return {
            "snapshot": version(),
            "hash": verify(sql(f"SELECT {projection} FROM {table}").collect(), FINAL),
        }

    if iceberg:
        sql("CREATE NAMESPACE IF NOT EXISTS lake.lab")
        for name in ("payments", "pyappend", "duckappend"):
            sql(f"""CREATE TABLE lake.lab.{name} ({COLUMNS}) USING iceberg
                TBLPROPERTIES ('format-version'='2','write.merge.mode'='copy-on-write',
                'write.delete.mode'='copy-on-write')""")
    else:
        sql(f"CREATE TABLE {table} ({COLUMNS}) USING delta")
    sql(f"INSERT INTO {table} VALUES ('p1',10.25,1),('p2',55.00,1)")
    original = version()
    verify(sql(f"SELECT {projection} FROM {table}").collect(), BASE)
    sql(f"""MERGE INTO {table} AS t USING
        (SELECT * FROM VALUES ('p1',11.25,2),('p3',5.75,1) AS updates(transaction_id, amount, source_version)) s
        ON t.transaction_id=s.transaction_id
        WHEN MATCHED AND s.source_version>t.source_version THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *""")
    sql(f"DELETE FROM {table} WHERE transaction_id='p2'")
    sql(f"ALTER TABLE {table} ADD COLUMNS (currency STRING)")
    if iceberg:
        sql(f"ALTER TABLE {table} ADD PARTITION FIELD bucket(4,transaction_id)")
    current = version()
    if current == original:
        raise ValueError("El versionado de tabla no avanzó")
    if iceberg:
        old = sql(f"SELECT {projection} FROM {table} VERSION AS OF {original}")
    else:
        old = spark.read.format("delta").option("versionAsOf", original).load(DELTA)
    before = verify(old.collect(), BASE)
    actual = sql(f"SELECT {projection} FROM {table}")
    result = verify(actual.collect(), FINAL)
    if not iceberg:
        actual.write.mode("errorifexists").parquet(PARQUET)
        verify(spark.read.parquet(PARQUET).collect(), FINAL)
    return {
        "original": original,
        "current": current,
        "before_hash": before,
        "hash": result,
        "currency_nullable": sql(f"SELECT * FROM {table}").schema["currency"].nullable,
    }


def main():
    kind, action = sys.argv[1:]
    folder = Path(os.environ["G0_KEYS"])
    spark = session(kind, folder)
    try:
        result = run(spark, kind, action)
        result.update(spark=spark.version, format=kind)
        (folder / (kind + "-" + action + ".json")).write_text(json.dumps(result))
        print(json.dumps(result))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
