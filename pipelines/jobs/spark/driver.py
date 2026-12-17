"""Punto de entrada de los procesos de Spark submit."""

import sys
from uuid import UUID

from pe.axiz.pipelines.jobs.spark.runtime import control, session


def main():
    if sys.argv[1] in ("P09", "P27", "P16", "M01"):
        from pe.axiz.pipelines.jobs.spark.history import execute as history

        history(sys.argv[1], UUID(sys.argv[2]))
        return
    if sys.argv[1] in ("P13", "P21", "P22"):
        from pe.axiz.pipelines.jobs.spark.lab import execute as lab

        lab(sys.argv[1], UUID(sys.argv[2]))
        return
    if sys.argv[1] in ("P24_ICEBERG", "P24_DELTA"):
        from pe.axiz.pipelines.jobs.spark.maintenance import execute as compact

        compact(sys.argv[1], UUID(sys.argv[2]))
        return
    if sys.argv[1] == "M07_BATCH":
        from pe.axiz.pipelines.jobs.spark.batch_scores import publish

        publish(UUID(sys.argv[2]))
        return
    if sys.argv[1] == "M07_RESOLVE":
        from pe.axiz.pipelines.jobs.spark.prediction_resolution import publish as resolve_prediction

        resolve_prediction(UUID(sys.argv[2]))
        return
    if sys.argv[1] == "M08_AGGREGATES":
        from pe.axiz.pipelines.jobs.spark.risk_aggregates import publish as publish_aggregates

        publish_aggregates(UUID(sys.argv[2]))
        return
    if sys.argv[1] in ("F02", "M07"):
        from pe.axiz.pipelines.jobs.spark.risk import reconcile

        reconcile(sys.argv[1], UUID(sys.argv[2]))
        return
    if sys.argv[1] == "--stage":
        from pe.axiz.pipelines.jobs.spark.projection import stage

        stage(UUID(sys.argv[2]))
        return
    if sys.argv[1] == "--gold":
        from pe.axiz.pipelines.jobs.spark.gold import build

        build(UUID(sys.argv[2]))
        return
    if sys.argv[1] == "probe":
        spark = session("probe")
        try:
            spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.silver")
            print("STANDALONE", spark.sparkContext.master, spark.range(50).count())
            spark.sql("SHOW NAMESPACES IN lake").show()
        finally:
            spark.stop()
        return
    from pe.axiz.pipelines.jobs.spark.silver import execute

    if sys.argv[1] == "--resolve":
        from pe.axiz.pipelines.jobs.python.processing.plans import freeze

        with control() as db:
            plan = freeze(db, sys.argv[2])
        if not plan:
            raise ValueError("Sin plan pendiente")
        execute(UUID(plan))
        return
    execute(UUID(sys.argv[1]))


if __name__ == "__main__":
    main()
