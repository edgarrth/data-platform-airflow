"""Escritura de cortes completos con MERGE por grano y verificación multiconjunto."""

import re

GRAINS = {
    "dim_date": ("business_date",),
    "dim_currency": ("currency", "target_currency"),
    "dim_customer": ("customer_id",),
    "dim_merchant": ("merchant_key",),
    "fct_payments": ("transaction_id",),
    "fct_authorizations": ("authorization_id",),
    "fct_settlements": ("settlement_id",),
    "fct_disputes": ("dispute_id",),
    "mart_daily_payment_metrics": ("business_date", "currency"),
    **{
        name: ("business_date", "merchant_id", "currency")
        for name in ("mart_merchant_metrics", "mart_reconciliation", "mart_risk_disputes")
    },
}


def materialize(spark, table, expected, grain, *, partition=False):
    """El origen debe ser un corte íntegro congelado. Jamás pasar sólo el delta."""
    if not re.fullmatch(r"lake\.(gold|silver)\.[a-z_]+", table):
        raise ValueError("Tabla fuera del catálogo financiero")
    cols = expected.columns
    if (
        not grain
        or not set(grain) <= set(cols)
        or len(cols) != len(set(cols))
        or not all(re.fullmatch("[a-z_][a-z_0-9]*", c) for c in cols)
    ):
        raise ValueError("Grano o columnas inválidos")
    stage = "candidate_" + table.split(".")[-1]
    expected.createOrReplaceTempView(stage)
    keys = ",".join(grain)
    nulls = " OR ".join(f"{k} IS NULL" for k in grain)
    total, unique, invalid = spark.sql(
        f"SELECT count(*),count(distinct struct({keys})),count_if({nulls}) FROM {stage}"
    ).first()
    if not total or invalid or total != unique:
        raise ValueError("Grano nulo, vacío o repetido en " + table)
    clause = "PARTITIONED BY (business_date)" if partition and "business_date" in cols else ""
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {table} ({expected.schema.toDDL()})
      USING iceberg {clause} TBLPROPERTIES ('format-version'='2')""")
    schema = spark.table(table).schema
    if schema.simpleString() != expected.schema.simpleString():
        raise ValueError("Cambio de contrato en " + table)
    previous = spark.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name='main'").first()
    if previous:
        join = " AND ".join(f"t.{k}=s.{k}" for k in grain)
        from pyspark.sql import functions as F

        base = spark.sql(f"SELECT * FROM {table} VERSION AS OF {int(previous[0])}")
        upserts = expected.exceptAll(base).withColumn("_removed", F.lit(False))
        deleted = base.join(expected.select(*grain), list(grain), "left_anti").withColumn(
            "_removed", F.lit(True)
        )
        delta = upserts.unionByName(deleted).persist()
        delta.createOrReplaceTempView(stage + "_changes")
        assignments = ",".join(f"{col}=s.{col}" for col in cols)
        values = ",".join(f"s.{col}" for col in cols)
        try:
            if not delta.isEmpty():
                spark.sql(f"""MERGE INTO {table} t USING {stage}_changes s ON {join}
            WHEN MATCHED AND s._removed THEN DELETE
            WHEN MATCHED THEN UPDATE SET {assignments}
            WHEN NOT MATCHED AND NOT s._removed THEN INSERT ({",".join(cols)}) VALUES ({values})""")
        finally:
            delta.unpersist()
            spark.catalog.dropTempView(stage + "_changes")
    else:
        spark.sql(f"INSERT INTO {table} SELECT * FROM {stage}")
    snap = spark.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name='main'").first()[0]
    frozen = spark.sql(f"SELECT * FROM {table} VERSION AS OF {int(snap)}")
    if expected.exceptAll(frozen).unionByName(frozen.exceptAll(expected)).take(1):
        raise ValueError(
            "El resultado incremental difiere de la reconstrucción completa en " + table
        )
    return frozen, dict(
        snapshot=snap,
        previous=previous[0] if previous else None,
        rows=total,
        grain=list(grain),
        mode="merge" if previous else "initial",
        full_match=True,
    )
