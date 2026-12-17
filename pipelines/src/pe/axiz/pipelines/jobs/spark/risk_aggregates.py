"""M08 publica agregados por versión, canal, cohorte y revisión de evaluación."""

from pyspark.sql import functions as F

from ..python.ml.risk_aggregates import RISK_TOTALS
from ..python.processing.plans import digest
from . import runtime
from .risk import merge

SCHEMA = """source_id STRING, model_id STRING, candidate_id STRING, evaluation_revision BIGINT,
    label_release_id STRING, as_of STRING, channel STRING, week_start STRING, week_end STRING,
    state STRING, count BIGINT, positive_count BIGINT, eligible BIGINT, coverage DOUBLE,
    tp BIGINT, tn BIGINT, fp BIGINT, fn BIGINT, threshold DOUBLE""" + "".join(
    ", " + name + " DOUBLE" for name in RISK_TOTALS
)


def publish(key):
    from pe.axiz.pipelines.jobs.spark.history import write

    with runtime.control() as db:
        db.execute("SELECT pg_advisory_lock(hashtextextended('edep.ml.risk_aggregates',0))")
        if db.execute(
            "SELECT 1 FROM ml_control.risk_aggregate_commit WHERE publication_id=%s", (key,)
        ).fetchone():
            return
        rows, sha = db.execute(
            "SELECT evaluations,payload_sha256 FROM ml_control.risk_aggregate_plan WHERE publication_id=%s",
            (key,),
        ).fetchone()
        if sha != digest(rows):
            raise ValueError("El agregado M08 perdió su manifest exacto")
        spark = runtime.session("risk-aggregates")
        try:
            table = "lake.gold_ml.risk_aggregates"
            frame = (
                spark.createDataFrame(rows, SCHEMA)
                .withColumn("as_of", F.to_timestamp("as_of"))
                .withColumn("week_start", F.to_date("week_start"))
                .withColumn("week_end", F.to_date("week_end"))
                .withColumn("fpr", F.expr("fp / nullif(fp + tn, 0)"))
                .withColumn("observed_adverse_rate", F.expr("positive_count / nullif(count, 0)"))
                .withColumn(
                    "weighted_probability",
                    F.expr("probability_weighted_exposure / nullif(scored_exposure, 0)"),
                )
                .withColumn("revision", F.col("evaluation_revision"))
                .withColumn("payload_hash", F.sha2(F.to_json(F.struct("*")), 256))
            )
            spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.gold_ml")
            if spark.catalog.tableExists(table):
                snapshot = merge(spark, table, frame, "source_id")
            else:
                snapshot = write(spark, "gold_ml", "risk_aggregates", frame)["snapshot"]
            db.execute(
                """INSERT INTO ml_control.risk_aggregate_commit(publication_id,snapshot_id)
                   VALUES (%s,%s)""",
                (key, snapshot),
            )
        finally:
            spark.stop()
