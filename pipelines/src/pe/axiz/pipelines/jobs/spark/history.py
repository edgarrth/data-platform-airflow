"""P09/P27/P16/M01. Observaciones al corte y etiquetas con maduración independiente."""

import gzip
import json
from contextlib import closing
from datetime import date
from uuid import UUID

from ..python.ml.datasets import HORIZON, commit, fetch, put, read, resolve, storage
from . import runtime

SCHEMA = """source_id STRING, family STRING,entity_id STRING,merchant_id STRING,customer_id STRING,
 t0 DATE,observed_at DATE,available_at DATE,exposure DOUBLE,activity INT,ratio DOUBLE,anomaly INT,
 audit_group STRING,outcome_status STRING,label_available_at DATE,event_date DATE,days_past_due INT"""
FACTS = {
    "credit": "fct_credit_exposure",
    "merchant": "fct_merchant_obligation",
    "fraud": "fct_fraud_outcome",
}
SILVER = {
    "credit": "credit_account_history",
    "merchant": "merchant_obligation_history",
    "fraud": "fraud_case_history",
}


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
    return (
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
    spark.sql(f"INSERT OVERWRITE {table} SELECT * FROM risk_input")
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
        frame = spark.createDataFrame(
            [canonical(row) for row in rows if row["family"] == family], SCHEMA
        )
        result[family] = write(spark, "silver", SILVER[family], frame)
    return result


def gold(db, spark, refs):
    history = {**read(db, refs["P09"]), **read(db, refs["P27"])}
    result = {}
    for family, info in history.items():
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
        result[family] = write(spark, "gold", FACTS[family], facts)
    return result


def features(db, spark, refs, key):
    history = read(db, refs["P26"])
    if set(history["catalog"]) != set(FACTS):
        raise ValueError("Gold sin referencias de gobierno")
    pieces = []
    for family, name in FACTS.items():
        snap = int(history[family]["snapshot"])
        pieces.append(f"SELECT * FROM lake.gold.{name} VERSION AS OF {snap}")
    spark.sql(" UNION ALL ".join(pieces)).createOrReplaceTempView("history_cut")
    frame = spark.sql("""SELECT source_id,family,entity_id,t0,observed_at,available_at,
      log1p(exposure) AS log_exposure,activity,ratio,anomaly FROM history_cut
      WHERE observed_at<=t0 AND available_at<=t0""")
    labels = spark.sql(
        """SELECT source_id, label, label_available_at, audit_group FROM history_cut"""
    )
    f = write(spark, "gold_ml", "risk_features", frame)
    y = write(spark, "gold_ml", "risk_labels", labels)
    if f["count"] != y["count"]:
        raise ValueError("Cobertura de features inconsistente")
    with closing(storage()) as s3:
        for name, info in (("risk_features", f), ("risk_labels", y)):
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
    return dict(features=f, labels=y, gold=refs["gold_release_id"])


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
