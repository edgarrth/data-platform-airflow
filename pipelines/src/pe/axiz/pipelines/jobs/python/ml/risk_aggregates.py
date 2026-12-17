"""Congelar el resumen público de las evaluaciones M08."""

from datetime import UTC, datetime
from uuid import NAMESPACE_URL, uuid5

from psycopg.types.json import Jsonb

from ..processing.plans import digest

VIEW = (
    "model_id",
    "candidate_id",
    "evaluation_revision",
    "label_release_id",
    "as_of",
    "channel",
    "week_start",
    "week_end",
    "state",
    "count",
    "positive_count",
    "eligible",
    "coverage",
    "tp",
    "tn",
    "fp",
    "fn",
    "threshold",
)
RISK_TOTALS = (
    "scored_exposure",
    "probability_weighted_exposure",
    "synthetic_lgd",
    "expected_loss",
    "fraud_amount_detected",
    "fraud_amount_missed",
)


def exposure_components(rows, threshold, family):
    import numpy as np

    if rows.empty:
        return None
    exposure = np.expm1(rows.log_exposure.to_numpy(dtype=float))
    prob = rows.prediction_score.to_numpy(dtype=float)
    if not np.isfinite(exposure).all() or (exposure < 0).any():
        raise ValueError("La exposición de la cohorte es inválida")
    total = float(np.dot(exposure, prob))
    out = dict(scored_exposure=float(exposure.sum()), probability_weighted_exposure=total)
    if family in {"credit", "merchant"}:
        # Supuesto explícito de pérdida uniforme para la cartera sintética.
        lgd = 0.40
        out.update(synthetic_lgd=lgd, expected_loss=total * lgd)
    elif family == "fraud":
        confirmed = rows.label.to_numpy(dtype=int) == 1
        review = prob >= threshold
        out.update(
            fraud_amount_detected=float(exposure[confirmed & review].sum()),
            fraud_amount_missed=float(exposure[confirmed & ~review].sum()),
        )
    return out


def freeze(db, stamp):
    cutoff = datetime.fromisoformat(stamp)
    if cutoff.tzinfo is None:
        raise ValueError("El corte M08 requiere zona horaria")
    as_of = cutoff.astimezone(UTC).isoformat()
    evaluations = db.execute(
        """SELECT DISTINCT ON (e.model_id,e.candidate_id)
                  e.model_id,e.candidate_id,e.revision,e.label_release_id,e.result
           FROM ml_control.evaluation e
           JOIN ml_control.candidate c ON c.candidate_id=e.candidate_id AND c.model_id=e.model_id
           WHERE e.process='M08' AND e.as_of=%s
             AND EXISTS (
                 SELECT 1 FROM ml_control.activation a
                 JOIN ml_control.approval p ON p.approval_id=a.approval_id
                 JOIN ml_control.validation v ON v.validation_id=p.validation_id
                 WHERE a.model_id=e.model_id AND a.candidate_id=e.candidate_id
                   AND v.candidate_id=a.candidate_id AND v.decision='APPROVED')
           ORDER BY e.model_id,e.candidate_id,e.revision DESC""",
        (as_of,),
    ).fetchall()
    rows = []
    for name, candidate, revision, labels, report in evaluations:
        for channel, measurements in (
            ("BATCH", report),
            ("REALTIME", report.get("realtime_performance")),
        ):
            if not measurements:
                continue
            values = dict(
                **{key: measurements.get(key) for key in VIEW[6:]},
                **{key: (measurements.get("risk_totals") or {}).get(key) for key in RISK_TOTALS},
                model_id=name,
                candidate_id=str(candidate),
                evaluation_revision=revision,
                label_release_id=str(labels) if labels else None,
                as_of=as_of,
                channel=channel,
            )
            values["source_id"] = digest([name, str(candidate), revision, as_of, channel]).hex()
            rows.append(values)
    if not rows:
        return None
    sha = digest(rows)
    identity = uuid5(NAMESPACE_URL, "M08:" + sha.hex())
    db.execute(
        """INSERT INTO ml_control.risk_aggregate_plan(publication_id,as_of,evaluations,payload_sha256)
           VALUES (%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
        (identity, as_of, Jsonb(rows), sha),
    )
    return str(identity)
