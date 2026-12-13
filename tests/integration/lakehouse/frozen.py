"""Verifica con Spark distribuido un candidato existente sin publicarlo ni cambiar el catálogo."""

from contextlib import closing
from unittest.mock import patch

from pe.axiz.pipelines.jobs.python.governance.fields import COLUMNS
from pe.axiz.pipelines.jobs.spark import facts, gold, runtime, silver
from pe.axiz.pipelines.jobs.spark.incremental import GRAINS


def run(spark, db, s3):
    from pyspark.sql import functions as F

    db.execute("SET default_transaction_read_only=on")
    cuts = db.execute(
        "SELECT silver FROM control.gold_candidate WHERE built_at IS NOT NULL ORDER BY built_at DESC LIMIT 1"
    ).fetchone()[0]
    counts = {}

    def stage(name, frame, keys):
        assert frame.columns == COLUMNS[name].split(), (name, frame.columns)
        frame.persist()
        count, distinct = frame.select(F.count("*"), F.count_distinct(*keys)).first()
        if not count or distinct != count:
            raise ValueError("Grano incorrecto en " + name)
        frame.createOrReplaceTempView(name)
        counts[name] = count
        print("VERIFIED", name, count, flush=True)

    def staged(session, inputs, name):
        return session.table(name)

    with patch.object(facts, "read", staged):
        for name, reader in (
            ("references", silver.references),
            ("authorizations", facts.authorizations),
            ("payments", facts.payments),
            ("disputes", facts.disputes),
        ):
            inputs = db.execute(
                "SELECT inputs FROM control.silver_plan WHERE plan_id=%s", (cuts[name]["plan"],)
            ).fetchone()[0]
            for dataset, (df, key) in reader(spark, db, s3, inputs).items():
                stage(dataset, df, [key])
    snap = int(cuts["settlements"]["snapshots"]["settlements"])
    stage(
        "settlements",
        spark.sql(f"SELECT * FROM lake.silver.settlements VERSION AS OF {snap}"),
        ["settlement_id"],
    )
    for name, sql in {**gold.DIMENSIONS, **gold.FACTS, **gold.MARTS}.items():
        stage(name, spark.sql(sql), GRAINS[name])
    print("PASS", gold.verify(spark, cuts, counts), flush=True)


if __name__ == "__main__":
    spark = runtime.session("frozen")
    try:
        with runtime.control() as db, closing(runtime.storage()) as s3:
            run(spark, db, s3)
    finally:
        spark.stop()
