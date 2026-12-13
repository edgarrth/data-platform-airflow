"""Snapshots idempotentes para las revisiones emitidas por Flink."""

from contextlib import closing
from uuid import UUID, uuid5

from psycopg.types.json import Jsonb

from ..python.processing.plans import digest
from ..python.streaming.risk import TOPICS, decode, owner
from . import runtime

GOLD_SCHEMA = """prediction_id STRING,revision BIGINT,payload_hash STRING,event_id STRING,transaction_id STRING,authorization_id STRING,
          merchant_id STRING,currency STRING,occurred_at TIMESTAMP,emitted_at TIMESTAMP,status STRING,signal_count BIGINT,amount DECIMAL(24,2),
          score DOUBLE,model_id STRING,model_version STRING,job STRING,generation BIGINT,topic STRING,partition_id INT,kafka_offset BIGINT,window_id STRING,
          inference_channel STRING, decision_at TIMESTAMP, silver_snapshot_id BIGINT, model_sha256 STRING, feature_snapshot_id STRING, threshold DOUBLE"""


def merge(spark, table, frame, field):
    if table == "lake.gold_ml.predictions":
        from pyspark.sql import functions as F

        spark.sql(
            f"CREATE TABLE IF NOT EXISTS {table} ({GOLD_SCHEMA}) USING iceberg TBLPROPERTIES ('format-version'='2')"
        )
        for name, kind in (
            ("model_sha256", "STRING"),
            ("feature_snapshot_id", "STRING"),
            ("threshold", "DOUBLE"),
        ):
            if name not in spark.table(table).columns:
                spark.sql(f"ALTER TABLE {table} ADD COLUMN {name} {kind}")
        # Los primeros snapshots REALTIME heredaron NOT NULL del literal de Spark.
        # BATCH conserva el corte de features, sin inventar un snapshot operacional.
        if not spark.table(table).schema["silver_snapshot_id"].nullable:
            spark.sql(f"ALTER TABLE {table} ALTER COLUMN silver_snapshot_id DROP NOT NULL")
            spark.catalog.refreshTable(table)
        dest = spark.table(table).schema
        frame = frame.select(
            *[
                F.col(col.name)
                if col.name in frame.columns
                else F.lit(None).cast(col.dataType).alias(col.name)
                for col in dest
            ]
        )
        if frame.where(
            """inference_channel IS NULL OR inference_channel NOT IN ('REALTIME','BATCH')
               OR (inference_channel='REALTIME' AND silver_snapshot_id IS NULL)
               OR (inference_channel='BATCH' AND (silver_snapshot_id IS NOT NULL
                 OR feature_snapshot_id IS NULL OR model_sha256 IS NULL OR model_version IS NULL
                 OR score IS NULL OR threshold IS NULL))"""
        ).take(1):
            raise ValueError("Predicción sin procedencia válida para su canal")
    if table == "lake.silver.risk_predictions" and spark.catalog.tableExists(table):
        for name, kind in (
            ("model_sha256", "STRING"),
            ("feature_snapshot_id", "STRING"),
            ("threshold", "DOUBLE"),
        ):
            if name not in spark.table(table).columns:
                spark.sql(f"ALTER TABLE {table} ADD COLUMN {name} {kind}")
        frame = frame.select(*spark.table(table).columns)
    frame.createOrReplaceTempView("risk_stage")
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {table} ({frame.schema.toDDL()}) USING iceberg TBLPROPERTIES ('format-version'='2')"
    )
    keys = f"t.{field}=s.{field} AND t.revision=s.revision"
    if spark.sql(
        f"SELECT 1 FROM risk_stage s JOIN {table} t ON {keys} WHERE t.payload_hash<>s.payload_hash LIMIT 1"
    ).take(1):
        raise ValueError("Conflicto de revisión publicada")
    spark.sql(f"MERGE INTO {table} t USING risk_stage s ON {keys} WHEN NOT MATCHED THEN INSERT *")
    snapshot = spark.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name='main'").first()[0]
    verified = spark.sql(
        f"SELECT count(*) FROM risk_stage s JOIN {table} VERSION AS OF {snapshot} t ON {keys} AND t.payload_hash=s.payload_hash"
    ).first()[0]
    if verified != frame.count():
        raise ValueError("Cobertura de snapshot incompleta")
    return snapshot


def reconcile(process, window):
    with runtime.control() as db, closing(runtime.storage()) as s3:
        row = db.execute(
            """SELECT w.dataset,w.generation,w.record_count FROM control.stream_window w JOIN control.transport_outbox o USING(window_id)
            WHERE w.window_id=%s AND o.dispatched_at IS NOT NULL AND o.quarantined_at IS NULL""",
            (window,),
        ).fetchone()
        if not row or process != owner(row[0]):
            raise ValueError("Ventana no asignada al proceso")
        topic, generation, inputs = row
        name, field, _ = TOPICS[topic]
        db.execute("SELECT pg_advisory_lock(hashtextextended(%s,0))", ("edep.risk." + name,))
        if db.execute(
            "SELECT 1 FROM control.risk_publication WHERE window_id=%s", (window,)
        ).fetchone():
            return
        item = dict(window_id=str(window), generation=str(generation), dataset=topic)
        rows = list(decode(db, s3, item))
        if not rows:
            raise ValueError("No hay revisiones válidas")
        schema = f"""{field} STRING,revision BIGINT,payload_hash STRING,event_id STRING,transaction_id STRING,authorization_id STRING,
          merchant_id STRING,currency STRING,occurred_at STRING,emitted_at STRING,status STRING,signal_count BIGINT,amount DECIMAL(24,2),
          score DOUBLE,model_id STRING,model_version STRING,job STRING,generation BIGINT,topic STRING,partition_id INT,kafka_offset BIGINT,window_id STRING"""
        if process == "M07":
            schema += ",model_sha256 STRING,feature_snapshot_id STRING,threshold DOUBLE"
        spark = runtime.session(name)
        try:
            from pyspark.sql import functions as F

            frame = (
                spark.createDataFrame(rows, schema)
                .withColumn("occurred_at", F.to_timestamp("occurred_at"))
                .withColumn("emitted_at", F.to_timestamp("emitted_at"))
            )
            if process == "M07":
                frame = frame.withColumn("inference_channel", F.lit("REALTIME")).withColumn(
                    "decision_at", F.col("occurred_at")
                )
            snap = merge(spark, "lake.silver." + name, frame, field)
            gold = None
            if process == "M07":
                spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.gold_ml")
                frozen = spark.sql(
                    f"SELECT * FROM lake.silver.risk_predictions VERSION AS OF {snap}"
                ).join(frame.select(field, "revision"), [field, "revision"], "left_semi")
                gold = merge(
                    spark,
                    "lake.gold_ml.predictions",
                    frozen.withColumn("silver_snapshot_id", F.lit(snap)),
                    field,
                )
            evidence = dict(
                dataset=name, silver=snap, gold=gold, rows=len(rows), window=str(window)
            )
            with db.transaction():
                db.execute(
                    """INSERT INTO control.risk_publication(window_id,owner,dataset,snapshot_id,gold_snapshot_id,input_count,output_count,checksum)
                    VALUES(%s,%s,%s,%s,%s,%s,%s,%s)""",
                    (window, process, name, snap, gold, inputs, len(rows), digest(evidence)),
                )
                db.execute(
                    """INSERT INTO control.metadata_outbox(event_id,entity_key,event_type,payload)
                VALUES(%s,%s,'RISK_SNAPSHOT',%s)""",
                    (uuid5(UUID(str(window)), process), name, Jsonb(evidence)),
                )
            print("RISK_SNAPSHOT", evidence)
        finally:
            spark.stop()
