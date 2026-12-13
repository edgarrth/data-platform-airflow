"""Prepara sólo parámetros numéricos y observaciones puntuales de la versión aprobada."""

import gzip
import json
import math
from contextlib import closing
from datetime import UTC, date, datetime, time
from io import BytesIO
from uuid import UUID
from zoneinfo import ZoneInfo

from ..processing.plans import digest
from .datasets import fetch, read, storage
from .training import FEATURES, load


def available(value):
    # La fuente de entrenamiento conserva fechas sin hora. No anticipar la disponibilidad.
    return (
        datetime.combine(date.fromisoformat(value), time.max, tzinfo=ZoneInfo("America/Lima"))
        .astimezone(UTC)
        .isoformat()
    )


def bundle(db, key):
    key = str(UUID(key))
    if not db.execute(
        """SELECT 1 FROM ml_control.active a
        JOIN ml_control.approval p ON p.approval_id=a.approval_id
        JOIN ml_control.validation v ON v.validation_id=p.validation_id AND v.candidate_id=a.candidate_id
        JOIN ml_control.candidate c ON c.candidate_id=v.candidate_id
        JOIN ml_control.governance g ON g.candidate_id=c.candidate_id AND g.sha256=c.sha256
        WHERE a.model_id='transaction_fraud_detection' AND c.model_id=a.model_id
        AND a.candidate_id=%s AND v.decision='APPROVED' AND p.actor::text<>c.trainer""",
        (key,),
    ).fetchone():
        raise PermissionError("Sin activación independiente verificable para fraude")
    model, meta = load(db, key)
    if model["kind"] != "forest" or meta["family"] != "fraud":
        raise ValueError("Familia o estimador no admitido")
    ref = read(db, meta["dataset"])["features"]
    with closing(storage()) as s3:
        data = fetch(s3, "ml-artifacts", ref["object"])
    features = {}
    count = 0
    with gzip.GzipFile(fileobj=BytesIO(data)) as stream:
        for line in stream:
            row = json.loads(line)
            count += 1
            if row["family"] != "fraud":
                continue
            values = [float(row[k]) for k in FEATURES]
            if not all(math.isfinite(v) for v in values) or row["entity_id"] in features:
                raise ValueError("Vector no finito o entidad ambigua")
            features[row["entity_id"]] = dict(
                vector=values,
                day=row["t0"],
                feature_hash=digest(row).hex(),
                available_at=available(row["available_at"]),
                feature_event_time=available(row["observed_at"]),
            )
    if not features or count != ref["count"]:
        raise ValueError("Snapshot de features incompleto")
    return dict(
        model=model,
        features=features,
        model_version=key,
        artifact_sha256=meta["artifact"]["sha256"],
        threshold=meta["threshold"],
        threshold_version=meta["policy"]["version"],
        feature_snapshot_id=meta["dataset"],
        feature_contract=meta["contract"]["version"],
    )
