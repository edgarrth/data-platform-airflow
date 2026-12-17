"""P09/P27/P16/M01. Observaciones al corte y etiquetas con maduración independiente."""

import gzip
import json
import re
from contextlib import closing
from datetime import date
from uuid import UUID

from ..python.governance.fields import FACTS, OUTCOME_COLUMNS, OUTCOME_TABLES, RISK_MARTS, SILVER
from ..python.ml.datasets import HORIZON, commit, fetch, put, read, resolve, storage
from . import runtime

SCHEMA = """source_id STRING, family STRING,entity_id STRING,merchant_id STRING,customer_id STRING,
 t0 DATE,observed_at DATE,available_at DATE,exposure DOUBLE,activity INT,ratio DOUBLE,anomaly INT,
 audit_group STRING,outcome_status STRING,label_available_at DATE,event_date DATE,days_past_due INT"""


def canonical(row):
    outcome = row["outcome"]
    t0, observed, available, mature = (
        date.fromisoformat(i)
        for i in (row["t0"], row["observed_at"], row["available_at"], outcome["available_at"])
    )
    event = date.fromisoformat(outcome["event_date"]) if outcome["event_date"] else None
    if (
        not observed <= available <= t0
        or (mature - t0).days < HORIZON[row["family"]]
        or (event and not t0 < event <= mature)
        or outcome["status"] not in ("OPEN", "FINAL")
    ):
        raise ValueError("Disponibilidad de datos incompatible con el corte")
    result = (
        row["source_id"],
        row["family"],
        row["entity_id"],
        row["merchant_id"],
        row["customer_id"],
        t0,
        observed,
        available,
        row["exposure"],
        row["activity"],
        row["ratio"],
        row["anomaly"],
        row["audit_group"],
        outcome["status"],
        mature,
        event,
        outcome["days_past_due"],
    )
    if row["family"] != "merchant":
        return result
    category = row.get("merchant_category")
    if category is not None and not re.fullmatch(r"[0-9]{4}", category):
        raise ValueError("Categoría de comercio inválida al corte")
    return (*result, category)


def write(spark, namespace, name, frame):
    table = f"lake.{namespace}.{name}"
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS lake.{namespace}")
    frame.createOrReplaceTempView("risk_input")
    count, n = spark.sql("SELECT count(*),count(distinct source_id) FROM risk_input").first()
    if not count or n != count:
        raise ValueError("Identidad histórica incompleta")
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {table} ({frame.schema.toDDL()}) USING iceberg TBLPROPERTIES ('format-version'='2')"
    )
    if (
        "merchant_category" in frame.columns
        and "merchant_category" not in spark.table(table).columns
    ):
        spark.sql(f"ALTER TABLE {table} ADD COLUMN merchant_category STRING")
    columns = ",".join(spark.table(table).columns)
    spark.sql(f"INSERT OVERWRITE {table} SELECT {columns} FROM risk_input")
    snap = spark.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name='main'").first()[0]
    if spark.sql(f"SELECT count(*) FROM {table} VERSION AS OF {snap}").first()[0] != count:
        raise ValueError("Snapshot histórico parcial")
    return dict(
        snapshot=snap,
        count=count,
        columns=[dict(name=f.name, type=f.dataType.simpleString()) for f in frame.schema],
    )


def silver(db, spark, step, refs):
    parent = "P06" if step == "P09" else "P07"
    source = read(db, refs[parent])
    with closing(runtime.storage()) as s3:
        rows = json.loads(gzip.decompress(fetch(s3, "bronze", source["object"])))
    if len(rows) != source["count"]:
        raise ValueError("Corte Bronze incompleto")
    result = {}
    for family in ["credit", "merchant"] if parent == "P06" else ["fraud"]:
        schema = SCHEMA + ", merchant_category STRING" if family == "merchant" else SCHEMA
        frame = spark.createDataFrame(
            [canonical(row) for row in rows if row["family"] == family], schema
        )
        result[family] = write(spark, "silver", SILVER[family], frame)
        if family in OUTCOME_TABLES:
            history, _ = OUTCOME_TABLES[family]
            result[history] = write(
                spark, "silver", history, frame.select(*OUTCOME_COLUMNS.split())
            )
    return result


def gold(db, spark, refs):
    history = {**read(db, refs["P09"]), **read(db, refs["P27"])}
    result = {}
    for family, name in FACTS.items():
        info = history[family]
        frame = spark.sql(
            f"SELECT * FROM lake.silver.{SILVER[family]} VERSION AS OF {int(info['snapshot'])}"
        )
        frame.createOrReplaceTempView("observations")
        horizon = HORIZON[family]
        facts = spark.sql(f"""SELECT *,CASE WHEN outcome_status='FINAL' THEN
            CASE WHEN event_date>t0 AND event_date<=date_add(t0,{horizon})
             AND (family='fraud' OR (family='merchant' AND days_past_due>=30) OR
              (family='credit' AND days_past_due>=90)) THEN 1 ELSE 0 END END AS label
            FROM observations""")
        result[family] = write(spark, "gold", name, facts)
        if family in OUTCOME_TABLES:
            source, fact = OUTCOME_TABLES[family]
            result[fact] = write(
                spark,
                "gold",
                fact,
                spark.sql(
                    f"SELECT * FROM lake.silver.{source} VERSION AS OF {int(history[source]['snapshot'])}"
                ).join(facts.select("source_id", "label"), "source_id", "inner"),
            )
        facts.createOrReplaceTempView("risk_facts")
        merchant = family == "merchant"
        category = ",merchant_category" if merchant else ""
        identity = (
            "concat_ws(':',CAST(t0 AS STRING),coalesce(merchant_category,'unknown'))"
            if merchant
            else "CAST(t0 AS STRING)"
        )
        mart = spark.sql(f"""WITH cutoff AS (SELECT max(t0) AS as_of FROM risk_facts)
            SELECT {identity} source_id,t0 cohort_date,c.as_of,
                   CAST({horizon} AS INT) horizon_days,count(*) observations,
                   count_if(label IS NOT NULL AND label_available_at<=c.as_of) mature_observations,
                   count_if(label=1 AND label_available_at<=c.as_of) adverse_outcomes,
                   sum(CAST(exposure AS DECIMAL(24,2))) exposure,
                   sum(CASE WHEN label=1 AND label_available_at<=c.as_of
                            THEN CAST(exposure AS DECIMAL(24,2)) ELSE CAST(0 AS DECIMAL(24,2)) END
                   ) exposure_at_risk{category}
            FROM risk_facts CROSS JOIN cutoff c GROUP BY t0,c.as_of{category}""")
        # El seed de historia de riesgo usa una única unidad monetaria sintética.
        result[RISK_MARTS[family]] = write(spark, "gold", RISK_MARTS[family], mart)
    return result


def features(db, spark, refs, key):
    history = read(db, refs["P26"])
    if not set(FACTS) <= set(history["catalog"]):
        raise ValueError("Gold sin referencias de gobierno")
    pieces = []
    for family, name in FACTS.items():
        snap = int(history[family]["snapshot"])
        pieces.append(f"""SELECT source_id,family,entity_id,t0,observed_at,available_at,
          exposure,activity,ratio,anomaly,label,label_available_at,audit_group
          FROM lake.gold.{name} VERSION AS OF {snap}""")
    spark.sql(" UNION ALL ".join(pieces)).createOrReplaceTempView("history_cut")
    frame = spark.sql("""SELECT source_id,family,entity_id,t0,observed_at,available_at,
      log1p(exposure) AS log_exposure,activity,ratio,anomaly FROM history_cut
      WHERE observed_at<=t0 AND available_at<=t0""")
    labels = spark.sql(
        """SELECT source_id, label, label_available_at, audit_group FROM history_cut"""
    )
    layers = {"risk_features": frame, "risk_labels": labels}
    for family in FACTS:
        subset = frame.where(f"family='{family}'")
        layers["features_" + family] = subset
        layers["labels_" + family] = labels.join(
            subset.select("source_id"), "source_id", "left_semi"
        )
    views = {name: write(spark, "gold_ml", name, content) for name, content in layers.items()}
    if views["risk_features"]["count"] != views["risk_labels"]["count"] or any(
        views["features_" + family]["count"] != views["labels_" + family]["count"]
        for family in FACTS
    ):
        raise ValueError("Cobertura de features inconsistente")
    with closing(storage()) as s3:
        for name, info in views.items():
            frozen = spark.sql(
                f"SELECT * FROM lake.gold_ml.{name} VERSION AS OF {info['snapshot']} ORDER BY source_id"
            )
            payload = "\n".join(frozen.toJSON().toLocalIterator()).encode()
            info["object"] = put(
                s3,
                "ml-artifacts",
                f"datasets/{key}/{name}",
                gzip.compress(payload, mtime=0),
                "rows.jsonl.gz",
            )
    return dict(
        features=views["risk_features"],
        labels=views["risk_labels"],
        gold=refs["gold_release_id"],
        families={
            family: dict(features=views["features_" + family], labels=views["labels_" + family])
            for family in FACTS
        },
    )


def execute(step, key):
    if step not in ("P09", "P27", "P16", "M01") or not isinstance(key, UUID):
        raise ValueError("Operación de historia inválida")
    with runtime.control() as db:
        db.execute("SELECT pg_advisory_lock(hashtextextended('ml.history',0))")
        current, refs = resolve(db, step)
        if current != key:
            raise ValueError("Entrada de riesgo obsoleta")
        if db.execute("SELECT 1 FROM ml_control.dataset WHERE dataset_id=%s", (key,)).fetchone():
            read(db, key)
            return
        spark = runtime.session("risk-history-" + step)
        try:
            if step in ("P09", "P27"):
                result = silver(db, spark, step, refs)
            elif step == "P16":
                result = gold(db, spark, refs)
            else:
                result = features(db, spark, refs, key)
            commit(db, step, key, refs, result)
        finally:
            spark.stop()
