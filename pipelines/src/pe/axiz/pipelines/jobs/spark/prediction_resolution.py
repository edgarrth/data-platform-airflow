"""Materializar en Silver y Gold una corrección aprobada de M07."""

import base64
import json
from contextlib import closing
from decimal import Decimal
from uuid import UUID, uuid5

from psycopg.types.json import Jsonb
from pyspark.sql import functions as F

from ..python.processing.plans import digest
from ..python.streaming import predictions
from ..python.streaming.dispatch import records
from ..python.streaming.risk import validate
from . import runtime
from .risk import GOLD_SCHEMA, merge

SILVER = "lake.silver.risk_predictions"
GOLD = "lake.gold_ml.predictions"


def source(db, s3, approval):
    row = db.execute(
        """SELECT a.prediction_id,a.previous_revision,r.score,r.decision,
                  encode(r.artifact_sha256,'hex'),encode(r.feature_sha256,'hex'),r.recorded_at,
                  d.generation,d.topic,d.partition_id,d.kafka_offset,s.window_id,d.provenance
           FROM ml_control.prediction_resolution r
           JOIN ml_control.prediction_resolution_approval a USING(approval_id)
           JOIN ml_control.prediction_delivery d ON d.receipt=a.source_receipt
           JOIN control.stream_delivery s USING(generation,topic,partition_id,kafka_offset)
           JOIN control.transport_outbox o USING(window_id)
           WHERE r.approval_id=%s AND o.dispatched_at IS NOT NULL AND o.quarantined_at IS NULL""",
        (approval,),
    ).fetchone()
    if not row:
        raise PermissionError("Sin recálculo autorizado")
    (
        pid,
        previous,
        score,
        decision,
        artifact,
        features,
        published,
        gen,
        topic,
        part,
        offset,
        window,
        proof,
    ) = row
    item = dict(window_id=str(window), generation=str(gen), dataset=topic)
    original = None
    for record in records(db, s3, item):
        if record["partition"] == part and record["offset"] == offset:
            original = json.loads(base64.b64decode(record["value"], validate=True))
    if original is None:
        raise ValueError("Offset aprobado ausente del manifest Bronze")
    identity = validate(original, topic, predictions.assignment(db, original["generation"]))
    if (
        identity != pid
        or original["revision"] != previous
        or original["artifact_sha256"] != artifact
        or original["feature_hash"] != features
        or predictions.provenance(original) != proof
    ):
        raise ValueError("La revisión recalculada no corresponde a la evidencia Bronze")
    fields = (
        "event_id",
        "transaction_id",
        "authorization_id",
        "merchant_id",
        "currency",
        "occurred_at",
        "model_id",
        "model_version",
        "job",
        "generation",
        "decision_at",
        "feature_snapshot_id",
        "threshold",
    )
    return dict(
        **{key: original[key] for key in fields},
        prediction_id=pid,
        revision=previous + 1,
        emitted_at=published.isoformat(),
        status=decision,
        signal_count=None,
        amount=original.get("amount"),
        score=float(score),
        topic=topic,
        partition_id=part,
        kafka_offset=offset,
        window_id=str(window),
        inference_channel="REALTIME",
        model_sha256=artifact,
    )


def publish(approval):
    approval = UUID(str(approval))
    with runtime.control() as db, closing(runtime.storage()) as s3:
        db.execute("SELECT pg_advisory_lock(hashtextextended('edep.risk.risk_predictions',0))")
        if db.execute(
            "SELECT 1 FROM ml_control.prediction_resolution_commit WHERE approval_id=%s",
            (approval,),
        ).fetchone():
            return
        db.execute("SELECT ml_control.require_current_dispute(%s)", (approval,))
        values = source(db, s3, approval)
        sha = digest(dict(values, approval_id=str(approval)))
        values["payload_hash"] = sha.hex()
        values["amount"] = Decimal(values["amount"]) if values["amount"] is not None else None
        for key in ("occurred_at", "emitted_at", "decision_at"):
            values[key] = predictions.moment(values[key])
        schema = GOLD_SCHEMA.replace("silver_snapshot_id BIGINT, ", "")
        spark = runtime.session("prediction-resolution")
        try:
            spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.silver")
            spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.gold_ml")
            frame = spark.createDataFrame([values], schema)
            silver = merge(spark, SILVER, frame, "prediction_id")
            frozen = spark.sql(f"SELECT * FROM {SILVER} VERSION AS OF {silver}").join(
                frame.select("prediction_id", "revision"),
                ["prediction_id", "revision"],
                "left_semi",
            )
            gold = merge(
                spark, GOLD, frozen.withColumn("silver_snapshot_id", F.lit(silver)), "prediction_id"
            )
            with db.transaction():
                db.execute(
                    """INSERT INTO ml_control.prediction_resolution_commit
                       (approval_id,silver_snapshot_id,gold_snapshot_id,payload_sha256)
                       VALUES (%s,%s,%s,%s)""",
                    (approval, silver, gold, sha),
                )
                db.execute(
                    """INSERT INTO control.metadata_outbox(event_id,entity_key,event_type,payload)
                       VALUES (%s,'risk_predictions','RISK_SNAPSHOT',%s)""",
                    (
                        uuid5(approval, "M07_RESOLVE"),
                        Jsonb(
                            dict(
                                resolution_id=str(approval),
                                prediction_id=values["prediction_id"],
                                previous_revision=values["revision"] - 1,
                                revision=values["revision"],
                                silver=silver,
                                gold=gold,
                                dataset="risk_predictions",
                            )
                        ),
                    ),
                )
        finally:
            spark.stop()
