"""Recalcular una disputa usando el artefacto y la observación aprobados."""

import gzip
import json
from contextlib import closing
from datetime import datetime
from io import BytesIO
from uuid import UUID

from ..processing.plans import digest
from ..streaming.predictions import MODEL
from .datasets import fetch, read, storage
from .portable import score
from .realtime import available
from .training import load


def recalculate(db, approval):
    key = UUID(approval)
    with db.transaction():
        db.execute(
            "SELECT pg_advisory_xact_lock(hashtextextended(%s,0))", ("ml-resolution:" + str(key),)
        )
        row = db.execute(
            """SELECT a.prediction_id,d.candidate_id,d.decision_at,
                      encode(o.entity_key,'hex'),o.feature_snapshot_id,
                      encode(o.feature_sha256,'hex'),o.feature_event_time,o.feature_available_at,
                      encode(c.sha256,'hex')
               FROM ml_control.prediction_resolution_approval a
               JOIN ml_control.prediction_delivery d ON d.receipt=a.source_receipt
               JOIN ml_control.prediction_observation o USING(receipt)
               JOIN ml_control.candidate c ON c.candidate_id=d.candidate_id
               WHERE a.approval_id=%s AND c.model_id=%s
                 AND EXISTS (
                     SELECT 1 FROM ml_control.activation v
                     JOIN ml_control.approval p ON p.approval_id=v.approval_id
                     JOIN ml_control.validation t ON t.validation_id=p.validation_id
                     JOIN ml_control.governance g ON g.candidate_id=v.candidate_id
                     WHERE v.model_id=c.model_id AND v.candidate_id=c.candidate_id
                       AND t.candidate_id=c.candidate_id AND t.decision='APPROVED'
                       AND p.actor::text<>c.trainer AND g.sha256=c.sha256)""",
            (key, MODEL),
        ).fetchone()
        if row is None:
            raise PermissionError("Sin autorización sobre un artefacto aprobado")
        if db.execute(
            "SELECT 1 FROM ml_control.prediction_resolution WHERE approval_id=%s", (key,)
        ).fetchone():
            return str(key)
        db.execute("SELECT ml_control.require_current_dispute(%s)", (key,))
        _, candidate, t0, entity, dataset, feature_hash, observed, available_at, artifact = row
        if max(observed, available_at) > t0:
            raise ValueError("Observación posterior al instante de decisión")
        model, meta = load(db, candidate)
        if (
            str(dataset) != meta["dataset"]
            or artifact != meta["artifact"]["sha256"]
            or model["threshold"] != meta["threshold"]
            or meta["family"] != "fraud"
        ):
            raise ValueError("La aprobación no corresponde al snapshot del artefacto")
        features = read(db, dataset)["features"]
        with closing(storage()) as store:
            raw = fetch(store, "ml-artifacts", features["object"])
        matched = None
        count = 0
        with gzip.GzipFile(fileobj=BytesIO(raw)) as stream:
            for line in stream:
                count += 1
                feature = json.loads(line)
                if (
                    feature["family"] == "fraud"
                    and digest(["transaction", feature["entity_id"]]).hex() == entity
                    and digest(feature).hex() == feature_hash
                    and datetime.fromisoformat(available(feature["observed_at"])) == observed
                    and datetime.fromisoformat(available(feature["available_at"])) == available_at
                ):
                    if matched is not None:
                        raise ValueError("Observación congelada ambigua")
                    matched = feature
        if matched is None or count != features["count"]:
            raise ValueError("La observación congelada no está completa")
        _, estimates = score(model, [[matched[column] for column in model["features"]]])
        value = float(estimates[0])
        decision = "REVIEW" if value >= model["threshold"] else "PASS"
        db.execute(
            """INSERT INTO ml_control.prediction_resolution
               (approval_id,score,decision,artifact_sha256,feature_sha256)
               VALUES (%s,%s,%s,%s,%s)""",
            (key, value, decision, bytes.fromhex(artifact), bytes.fromhex(feature_hash)),
        )
    return str(key)
