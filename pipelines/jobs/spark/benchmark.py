"""Ensayo acotado de lectura y escritura en Kafka con PySpark 4.3.0."""

import json
import sys
import time
from pathlib import Path

from pyspark.sql import SparkSession


def main(port, mode, root):
    if mode not in ("rtm", "microbatch", "spark_stateful"):
        raise ValueError("Modo inválido")
    host = "127.0.0.1:" + str(int(port))
    spark = (
        SparkSession.builder.appName("edep-" + mode)
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", 1)
        .getOrCreate()
    )
    try:
        if spark.version != "4.3.0":
            raise ValueError("Se requiere el runtime aislado")
        spark.sparkContext.setLogLevel("WARN")
        raw = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", host)
            .option("subscribe", "stream.benchmark.input.v1")
            .option("startingOffsets", "earliest")
            .load()
        )
        fields = raw.selectExpr(
            "from_json(CAST(value AS STRING),'run string, event_id string, cents bigint, currency string, virtual_ms bigint') AS e"
        )
        result = fields.selectExpr(
            "e.run AS run",
            "e.event_id AS event_id",
            "e.cents * 2L AS scaled",
            "e.currency AS currency",
        )
        if mode == "spark_stateful":
            from pyspark.sql import functions as F

            decoded = fields.selectExpr("e.*", "timestamp_millis(e.virtual_ms) AS ts")
            result = (
                decoded.withWatermark("ts", "20 seconds")
                .groupBy("run", "currency", F.window("ts", "60 seconds"))
                .agg(F.collect_set(F.struct("event_id", "cents")).alias("items"))
                .selectExpr(
                    "run",
                    "currency",
                    "unix_millis(window.start) AS start_ms",
                    "currency AS event_id",
                    "size(items) AS count",
                    "aggregate(items,0L,(a,x)->a+x.cents) AS total",
                )
            )
        writer = (
            result.selectExpr("CAST(event_id AS STRING) AS key", "to_json(struct(*)) AS value")
            .writeStream.format("kafka")
            .option("kafka.bootstrap.servers", host)
            .option("topic", "stream.benchmark.output.v1")
            .option("checkpointLocation", str(root / "checkpoint"))
            .outputMode("update")
        )
        trigger = {"realTime": "15 seconds"} if mode == "rtm" else {"processingTime": "1 second"}
        query = writer.trigger(**trigger).start()
        (root / "ready").write_text(str(query.id))
        deadline = time.monotonic() + 150
        while not query.awaitTermination(0.25):
            if time.monotonic() > deadline:
                raise TimeoutError("Fin de presupuesto")
            if (root / "finish").exists() and (root / "checkpoint/commits/0").exists():
                break
        query.explain(extended=True)
        report = {
            "engine": spark.version,
            "trigger": trigger,
            "query": str(query.id),
            "batches": [json.loads(x.json) for x in query.recentProgress],
        }
        (root / "progress.json").write_text(json.dumps(report))
        query.stop()
    finally:
        spark.stop()


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2], Path(sys.argv[3]))
