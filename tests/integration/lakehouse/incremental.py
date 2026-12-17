"""Prueba Spark e Iceberg local con almacenamiento efímero ajeno a las tablas del laboratorio."""

from tempfile import TemporaryDirectory

from pe.axiz.pipelines.jobs.spark.incremental import materialize
from pyspark.sql import SparkSession


def run(spark):
    table = "lake.gold.mart_reconciliation"
    grain = ("business_date", "merchant_id", "currency")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.gold")

    def apply(records):
        frame = spark.sql(f"""SELECT CAST(day AS date) business_date,merchant_id,currency,amount
         FROM VALUES {records} AS m(day,merchant_id,currency,amount)""")
        return materialize(spark, table, frame, grain, partition=True)

    keep = "('2026-02-02','M2','USD',45)"
    first = f"('2026-02-01','M1','PEN',10),('2026-02-01','M2','USD',50),{keep}"
    second = f"('2026-02-01','M1','PEN',12),('2026-02-01','M3','USD',60),{keep}"
    before, base = apply(first)

    def files():
        return {
            r[0]
            for r in spark.sql(
                f"SELECT file_path FROM {table}.files WHERE partition.business_date=DATE '2026-02-02'"
            ).collect()
        }

    untouched = files()
    assert untouched
    after, update = apply(second)
    assert files() == untouched and update["previous"] == base["snapshot"]
    assert sorted(r.amount for r in before.collect()) == [10, 45, 50]
    assert sorted(r.amount for r in after.collect()) == [12, 45, 60]
    _, retry = apply(second)
    assert update["snapshot"] == retry["snapshot"] and retry["full_match"] and files() == untouched
    for bad in [keep + "," + keep, "('2026-02-01',NULL,'USD',80)"]:
        try:
            apply(bad)
        except ValueError as exc:
            assert "Grano" in str(exc)
        else:
            raise AssertionError("Se aceptó una clave repetida o nula")
    print("PASS Iceberg", base, update, retry, flush=True)


if __name__ == "__main__":
    with TemporaryDirectory() as tmp:
        spark = (
            SparkSession.builder.master("local[2]")
            .appName("incremental")
            .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog.lake.type", "hadoop")
            .config("spark.sql.catalog.lake.warehouse", tmp)
            .config(
                "spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
            )
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("ERROR")
        try:
            run(spark)
        finally:
            spark.stop()
