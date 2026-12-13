"""Ensayo G0 de Spark, Polaris e Iceberg con filas privadas verificadas en P11."""

import base64
import json
import sys
from datetime import date
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory

from pe.axiz.pipelines.jobs.spark import settlements_silver as job

from scripts.evidence import ROOT, record
from scripts.lakehouse.catalog import provision_catalog, provision_storage
from scripts.lakehouse.cluster import compose, prepare
from scripts.lakehouse.dependencies import ensure
from scripts.lakehouse.engine import session


def exercise(spark, source):
    day = date(2026, 1, 1)
    for row in source:
        row["business_date"] = date.fromisoformat(row["business_date"])
        for field in ("gross_amount", "fee", "net_amount"):
            row[field] = Decimal(row[field])
        row["beneficiary_account_ciphertext"] = base64.b64decode(
            row["beneficiary_account_ciphertext"], validate=True
        )
    settlements = spark.createDataFrame(source, job.PROTECTED_SCHEMA)
    payments = spark.createDataFrame(
        [("t1", "m1", Decimal("102"), "PEN"), ("t2", "m1", Decimal("204"), "PEN")], job.PAYMENTS
    )
    fees = spark.createDataFrame([("fee1", "m1", Decimal("0.01960784"), day)], job.FEES)
    included = ("a1", 1, "s1", "t1", "m1", "PEN", Decimal("10"), "INCLUDED")
    post = ("a2", 1, "s1", "t1", "m1", "PEN", Decimal("-10"), "POST_SETTLEMENT")
    snapshots = []
    for index, changes in enumerate(([included], [included, post]), start=1):
        adjustments = spark.createDataFrame(changes, job.ADJUSTMENTS)
        frame = job.conform(spark, settlements, payments, fees, adjustments).cache()
        try:
            snapshot = job.merge(spark, frame, 2, index)
            snapshots.append(snapshot)
            if index == 1:
                from pyspark.sql import functions as F

                try:
                    job.merge(spark, frame.withColumn("net_amount", F.col("net_amount") + 1), 2, 2)
                except ValueError:
                    pass
                else:
                    raise ValueError("Se admitió una revisión incompatible")
                if (
                    spark.sql(
                        f"SELECT snapshot_id FROM {job.TABLE}.refs WHERE name='main'"
                    ).first()[0]
                    != snapshot
                ):
                    raise ValueError("El rechazo modificó el snapshot")
        finally:
            frame.unpersist()
    if len(set(snapshots)) != 2:
        raise ValueError("Falta la revisión posterior")
    for snapshot, net in zip(snapshots, (110, 100), strict=True):
        rows = spark.sql(f"""SELECT settlement_id, net_amount, net_expected, net_current,
            beneficiary_account_ciphertext FROM {job.TABLE} VERSION AS OF {snapshot}
            ORDER BY settlement_id""").collect()
        if [tuple(row)[:4] for row in rows] != [("s1", 110, 110, net), ("s2", 200, 200, 200)]:
            raise ValueError("Diferencia monetaria en Silver")
        if any(
            r.beneficiary_account_ciphertext != s["beneficiary_account_ciphertext"]
            for r, s in zip(rows, source, strict=True)
        ):
            raise ValueError("Se alteró el campo protegido")
    return {
        "snapshots": snapshots,
        "net_reported_pen": "310.00",
        "net_current_pen": str(sum(row.net_current for row in rows)),
        "rejected_revision_preserved_snapshot": True,
        "ciphertext_preserved": True,
    }


def main():
    evidence = {
        "scope": "p11_protected_rows_spark_local_polaris_iceberg_synthetic_joins",
        "status": "FAIL",
    }
    try:
        source = json.load(sys.stdin)
        ensure()
        with TemporaryDirectory(dir=ROOT / "artifacts", prefix="silver-") as tmp:
            folder = Path(tmp)
            prepare(folder)
            try:
                compose(folder, "up", "-d", "--wait", "--wait-timeout", "120", "polaris")
                (folder / "storage.json").write_text(json.dumps(provision_storage(folder)))
                (folder / "clients.json").write_text(json.dumps(provision_catalog(folder)))
                spark = session("iceberg", folder)
                try:
                    evidence.update(exercise(spark, source))
                finally:
                    spark.stop()
            finally:
                compose(folder, "down", "--volumes", "--timeout", "8")
        evidence["status"] = "PASS"
    finally:
        print("Evidencia", record("p11-iceberg", evidence).relative_to(ROOT))


if __name__ == "__main__":
    main()
