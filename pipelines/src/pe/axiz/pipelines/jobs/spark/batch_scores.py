"""Publica sólo lotes congelados por M07. La clave de revisión es común a ambos canales."""

from uuid import uuid5

from psycopg.types.json import Jsonb

from ..python.processing.plans import digest
from . import runtime
from .risk import merge


def publish(batch_id):
    with runtime.control() as db:
        db.execute("SELECT pg_advisory_lock(hashtextextended('edep.risk.risk_predictions',0))")
        if db.execute(
            "SELECT 1 FROM ml_control.batch_commit WHERE batch_id=%s", (batch_id,)
        ).fetchone():
            return
        row = db.execute(
            """SELECT b.total,b.payload_hash,b.decision_at,c.model_id,b.candidate_id,b.generation,c.sha256,c.dataset_id,
          (c.manifest->>'threshold')::double precision
          FROM ml_control.batch_manifest b JOIN ml_control.candidate c USING(candidate_id)
          JOIN ml_control.activation a ON a.model_id=c.model_id AND a.generation=b.generation AND a.candidate_id=c.candidate_id
          WHERE b.batch_id=%s""",
            (batch_id,),
        ).fetchone()
        if not row:
            raise ValueError("No hay lote con modelo autorizado")
        total, sha, t0, name, key, generation, model_sha, features, threshold = row
        records = db.execute(
            """SELECT prediction_id,source_id,score,decision FROM ml_control.prediction
        WHERE batch_id=%s AND candidate_id=%s AND feature_snapshot_id=%s AND revision=1 ORDER BY prediction_id""",
            (batch_id, key, features),
        ).fetchall()
        if len(records) != total or digest(records) != sha:
            raise ValueError("Contenido del lote divergente")
        spark = runtime.session("ml_batch")
        try:
            spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.gold_ml")
            rows = [
                (
                    pid,
                    1,
                    digest(
                        [pid, source, value, status, model_sha.hex(), str(features), threshold]
                    ).hex(),
                    source,
                    t0,
                    status,
                    value,
                    name,
                    str(key),
                    generation,
                    str(batch_id),
                    "BATCH",
                    t0,
                    model_sha.hex(),
                    str(features),
                    threshold,
                )
                for pid, source, value, status in records
            ]
            stage = spark.createDataFrame(
                rows,
                "prediction_id string,revision bigint,payload_hash string,event_id string, occurred_at timestamp,status string,score double,model_id string,model_version string,generation bigint,window_id string,inference_channel string,decision_at timestamp,model_sha256 string,feature_snapshot_id string,threshold double",
            )
            snapshot = merge(spark, "lake.gold_ml.predictions", stage, "prediction_id")
            with db.transaction():
                db.execute(
                    "INSERT INTO ml_control.batch_commit(batch_id,snapshot_id) VALUES(%s,%s)",
                    (batch_id, snapshot),
                )
                db.execute(
                    """INSERT INTO control.metadata_outbox(event_id,entity_key,event_type,payload)
                 VALUES(%s,%s,'ML_BATCH',%s)""",
                    (
                        uuid5(batch_id, "commit"),
                        name,
                        Jsonb(dict(batch_id=str(batch_id), snapshot=str(snapshot), count=total)),
                    ),
                )
        finally:
            spark.stop()
