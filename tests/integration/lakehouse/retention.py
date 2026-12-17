"""Verificar la política de retención en la tabla real antes de simular VACUUM."""

from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession


def main():
    with TemporaryDirectory() as tmp:
        spark = (
            SparkSession.builder.config("spark.ui.enabled", "false")
            .config("spark.databricks.delta.snapshotPartitions", "2")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config(
                "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
            )
            .getOrCreate()
        )
        try:
            spark.sparkContext.setLogLevel("WARN")
            path = tmp + "/delta"
            ref = f"delta.`{path}`"
            spark.range(500).repartition(4).write.format("delta").option(
                "delta.deletedFileRetentionDuration", "interval 7 days"
            ).mode("errorifexists").save(path)
            detail = spark.sql(f"DESCRIBE DETAIL {ref}").first()
            assert detail["properties"]["delta.deletedFileRetentionDuration"] == "interval 7 days"
            spark.sql(f"OPTIMIZE {ref}").collect()
            assert spark.sql(f"VACUUM {ref} DRY RUN").count() == 0
            for version in (0, 1):
                assert (
                    spark.read.format("delta").option("versionAsOf", version).load(path).count()
                    == 500
                )
            print(
                "PASS Delta retention", detail["properties"]["delta.deletedFileRetentionDuration"]
            )
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
