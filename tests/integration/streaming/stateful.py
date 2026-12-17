"""Spark con archivos reales, duplicado, cambio de minuto y eventos fuera de orden."""

import json
from pathlib import Path
from tempfile import TemporaryDirectory

from pe.axiz.pipelines.jobs.spark import correlation
from pe.axiz.pipelines.jobs.spark.microbatch import execute, normalize
from pyspark.sql import SparkSession


def main(spark, tmp):
    events = [
        normalize(
            dict(
                event_id=str(i),
                event_time=f"2026-01-01T00:0{m}:01Z",
                currency="PEN",
                amount="12.70",
            )
        )
        for i, m in enumerate([0, 1, 0, 2])
    ]
    events.append(events[0])
    results = []
    for i in range(2):
        root = Path(tmp) / str(i)
        (root / "state-input").mkdir(parents=True)
        (root / "state-input" / "events.json").write_text(
            "".join(json.dumps(e) + "\n" for e in events)
        )
        result = execute(spark, str(root), events)
        assert result["windows"] == 3 and result["raw"] == 5 and result["unique"] == 4
        results.append(result)
    assert (
        results[0]["checksum"] == results[1]["checksum"]
        and results[0]["query_id"] != results[1]["query_id"]
    )
    print("PASS", results, flush=True)
    payment = correlation.project(
        dict(
            event_id="evt-000001",
            authorization_id="auth-000001",
            schema_version=1,
            transaction_id="txn-000001",
            occurred_at="2026-12-08T12:00:00Z",
            payload=dict(merchant_id="m-000001", amount="125.90", currency="PEN"),
        )
    )
    auth = dict(payment, event_id="late", occurred_at="2026-12-08T11:59:59+00:00")
    streams = dict(
        payments=[
            payment,
            dict(payment, event_id="unmatched", authorization_id="unknown"),
            dict(payment, event_id="outside", occurred_at="2026-12-08T12:05:00+00:00"),
        ],
        authorizations=[dict(auth, event_id="other", authorization_id="other"), auth],
    )
    for name, values in streams.items():
        path = Path(tmp) / name
        path.mkdir()
        (path / "events.json").write_text("".join(json.dumps(e) + "\n" for e in values))
    receipt = correlation.execute(spark, tmp, streams, catalog="local")
    assert receipt["matched"] == 1 and receipt["unmatched_payments"] == 2
    print("PASS correlation", receipt, flush=True)


if __name__ == "__main__":
    with TemporaryDirectory() as tmp:
        spark = (
            SparkSession.builder.config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog.local.type", "hadoop")
            .config("spark.sql.catalog.local.warehouse", tmp + "/iceberg")
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("WARN")
        try:
            main(spark, tmp)
        finally:
            spark.stop()
