"""Cohorte semanal sobre predicciones operativas publicadas y etiquetas maduras."""

from datetime import datetime, time, timedelta
from zoneinfo import ZoneInfo

from ..processing.plans import digest
from .cohort import mature_week, performance
from .risk_aggregates import exposure_components
from .training import POLICY, evaluate

LIMA = ZoneInfo("America/Lima")


def manifest_sha256(positions):
    return digest(
        [
            {key: value for key, value in position.items() if key not in {"receipt", "snapshot_id"}}
            for position in positions
        ]
    ).hex()


def selection(db, key, stamp, horizon):
    prior = db.execute(
        """SELECT i.realtime_positions, e.result->'realtime_performance'
           FROM ml_control.evaluation e
           LEFT JOIN ml_control.evaluation_input i USING(model_id,process,as_of,candidate_id,revision)
           WHERE e.candidate_id=%s AND e.as_of=%s AND e.process='M08' AND e.revision=1""",
        (key, stamp),
    ).fetchone()
    if prior is not None:
        positions, metrics = prior
        if metrics is None and positions is None:
            return None
        if (
            metrics is None
            or positions is None
            or digest(positions).hex() != metrics["positions_sha256"]
        ):
            raise ValueError("La selección comprometida del canal REALTIME cambió")
        return positions
    instant = datetime.fromisoformat(stamp)
    if instant.tzinfo is None:
        raise ValueError("Falta zona horaria del corte")
    day = instant.astimezone(LIMA).date()
    # La fuente registra disponibilidad por día. Mantener la semana abierta hasta
    # que haya terminado el domingo completo y su horizonte de maduración.
    start, end = mature_week(day - timedelta(days=1), horizon)
    rows = db.execute(
        """SELECT DISTINCT ON (p.prediction_id)
               p.prediction_id,p.revision,p.status,trim_scale(p.score)::text,p.representative,
               p.snapshot_id,encode(o.entity_key,'hex'),o.feature_snapshot_id::text,
               encode(o.feature_sha256,'hex'),p.decision_at
           FROM ml_control.model_prediction_index p
           LEFT JOIN ml_control.prediction_observation o ON o.receipt=p.representative
           WHERE p.candidate_id=%s AND p.channel='REALTIME'
             AND p.decision_at>=%s AND p.decision_at<%s
           ORDER BY p.prediction_id,p.revision DESC""",
        (
            key,
            datetime.combine(start, time.min, tzinfo=LIMA),
            datetime.combine(end + timedelta(days=1), time.min, tzinfo=LIMA),
        ),
    ).fetchall()
    return [
        dict(
            prediction_id=pid,
            revision=revision,
            status=status,
            score=score,
            receipt=receipt,
            snapshot_id=snapshot,
            entity_key=entity_key,
            feature_snapshot_id=features,
            feature_sha256=feature_hash,
            decision_date=decision.astimezone(LIMA).date().isoformat(),
        )
        for pid, revision, status, score, receipt, snapshot, entity_key, features, feature_hash, decision in rows
    ]


def measure(data, positions, stamp, horizon, model, meta, reference, *, include_totals=False):
    last_closed_day = datetime.fromisoformat(stamp).astimezone(LIMA).date() - timedelta(days=1)
    start, end = mature_week(last_closed_day, horizon)
    by_observation = {
        (digest(["transaction", entity]).hex(), day.isoformat()): index
        for index, entity, day in data[["entity_id", "t0"]].itertuples()
    }
    committed = [
        p for p in positions if p["status"] in {"PASS", "REVIEW"} and p["snapshot_id"] is not None
    ]
    eligible = []
    for position in committed:
        index = by_observation.get((position["entity_key"], position["decision_date"]))
        if (
            index is not None
            and position["feature_snapshot_id"] == meta["dataset"]
            and position["feature_sha256"] == data.at[index, "feature_sha256"]
        ):
            eligible.append((index, float(position["score"])))
    rows = data.loc[[index for index, _ in eligible]].copy()
    rows["prediction_score"] = [score for _, score in eligible]
    labelled = rows[rows.label.notna() & (rows.label_available_at <= last_closed_day)]
    coverage = len(labelled) / max(1, len(committed))
    result = evaluate(
        labelled,
        labelled.prediction_score.to_numpy(dtype=float),
        model["threshold"],
        coverage,
        meta["baseline"],
        schema=meta.get("evaluation_schema", 1),
    )
    result.update(
        state=performance(result, reference, meta["family"], POLICY),
        evaluation_status=result["state"],
        channel="REALTIME",
        manifest_sha256=manifest_sha256(positions),
        positions_sha256=digest(positions).hex(),
        week_start=start.isoformat(),
        week_end=end.isoformat(),
        snapshots=sorted({str(position["snapshot_id"]) for position in committed}),
        eligible=len(committed),
        unbound=len(committed) - len(eligible),
        pending=len(eligible) - len(labelled),
    )
    if include_totals:
        result["risk_totals"] = exposure_components(labelled, model["threshold"], meta["family"])
    return result
