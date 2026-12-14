"""Publicación CAS y evaluaciones sobre scores históricos inmutables."""

from datetime import UTC, date, datetime, timedelta
from uuid import UUID, uuid5

import numpy as np
from psycopg.types.json import Jsonb

from ..processing.plans import digest
from .cohort import decision, identity, performance, weekly
from .portable import score
from .training import CONTRACT, FEATURES, POLICY, distribution, evaluate, frame, load, split


def activate(db, approval):
    approval = UUID(approval)
    with db.transaction():
        row = db.execute(
            """SELECT c.model_id,c.candidate_id,a.expected_generation
         FROM ml_control.approval a JOIN ml_control.validation v USING(validation_id)
         JOIN ml_control.candidate c USING(candidate_id)
         JOIN ml_control.governance g ON g.candidate_id=c.candidate_id AND g.sha256=c.sha256
         WHERE a.approval_id=%s AND v.decision='APPROVED' AND a.actor::text<>c.trainer AND v.policy_version=%s""",
            (approval, POLICY["version"]),
        ).fetchone()
        if not row:
            raise PermissionError("No hay aprobación independiente verificable")
        name, key, expected = row
        db.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s,0))", (name,))
        load(db, key)
        active = db.execute(
            "SELECT generation,candidate_id,approval_id FROM ml_control.active WHERE model_id=%s",
            (name,),
        ).fetchone()
        if active and active[2] == approval:
            return str(key)
        if (active[0] if active else 0) != expected:
            raise ValueError("Generación del modelo desactualizada")
        db.execute(
            """INSERT INTO ml_control.activation(model_id,generation,candidate_id,approval_id,previous_candidate_id)
          VALUES(%s,%s,%s,%s,%s)""",
            (name, expected + 1, key, approval, active[1] if active else None),
        )
        db.execute(
            """INSERT INTO control.metadata_outbox(event_id,entity_key,event_type,payload)
            VALUES(%s,%s,'ML_ACTIVE',%s)""",
            (approval, name, Jsonb(dict(candidate_id=str(key), generation=expected + 1))),
        )
        return str(key)


def stability(baseline, values):
    """PSI y KS agrupado con los mismos cortes de la línea base."""
    values = np.asarray(values, dtype=float)
    valid = values[np.isfinite(values)]
    if not valid.size or not sum(baseline["counts"]):
        raise ValueError("Distribución sin soporte")
    counts = distribution(valid, baseline["edges"])["counts"]
    missing = int(values.size - valid.size)

    def normalized(array):
        x = np.asarray(array, dtype=float) + POLICY["smoothing"]
        return x / x.sum()

    p, q = normalized([*baseline["counts"], 0]), normalized([*counts, missing])
    return dict(
        psi=float(np.sum((q - p) * np.log(q / p))),
        ks_binned=float(np.max(np.abs(np.cumsum(p) - np.cumsum(q)))),
        baseline=baseline,
        observed=counts,
        null_count=missing,
        null_rate=missing / values.size,
    )


def psi(baseline, values):
    return stability(baseline, values)["psi"]


def drift_report(data, window, model, meta, scores):
    if len(window) < POLICY["min_observations"]:
        return dict(count=len(window), state="INSUFFICIENT_DATA")
    baseline = meta.get("score_distribution")
    if baseline is None:
        train, _ = split(data, "training", CONTRACT["calibration_days"][0])
        if len(train) != meta["training_rows"]:
            raise ValueError("Línea base histórica divergente")
        baseline = distribution(score(model, train[FEATURES].values)[1])
    measurements = {
        col: stability(meta["distributions"][col], window[col].values) for col in FEATURES
    }
    measurements["score"] = stability(baseline, window.source_id.map(scores).values)
    drift = {name: row["psi"] for name, row in measurements.items()}
    peak = max(drift.values())
    return dict(
        psi=drift,
        distributions=measurements,
        count=len(window),
        category="SCORE_DRIFT" if peak == drift["score"] else "FEATURE_DRIFT",
        state="CRITICAL"
        if peak >= POLICY["psi_critical"]
        else "DEGRADED"
        if peak >= POLICY["psi_warning"]
        else "HEALTHY",
    )


def persist(db, name, process, stamp, key, result):
    instant = datetime.fromisoformat(stamp)
    if not instant.tzinfo:
        raise ValueError("Falta zona horaria del corte")
    event = uuid5(key, process + "/" + instant.astimezone(UTC).isoformat())
    with db.transaction():
        db.execute(
            """INSERT INTO ml_control.evaluation(model_id,process,as_of,candidate_id,result)
          VALUES(%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
            (name, process, stamp, key, Jsonb(result)),
        )
        persisted = db.execute(
            "SELECT result FROM ml_control.evaluation WHERE model_id=%s AND process=%s AND as_of=%s AND candidate_id=%s",
            (name, process, stamp, key),
        ).fetchone()[0]
        if persisted != result:
            raise ValueError("Ya existe una evaluación con distinta cohorte para este corte")
        payload = dict(
            candidate_id=str(key),
            process=process,
            as_of=instant.astimezone(UTC).isoformat(),
            state=result["state"],
            result_sha256=digest(result).hex(),
        )
        db.execute(
            """INSERT INTO control.metadata_outbox(event_id,entity_key,event_type,payload)
                    VALUES(%s,%s,'ML_EVALUATION',%s) ON CONFLICT DO NOTHING""",
            (event, name, Jsonb(payload)),
        )
        if not db.execute(
            """SELECT 1 FROM control.metadata_outbox WHERE event_id=%s AND entity_key=%s
                    AND event_type='ML_EVALUATION' AND payload=%s""",
            (event, name, Jsonb(payload)),
        ).fetchone():
            raise ValueError("Evento de evaluación divergente")
    return persisted["state"]


def batch(db, name, key, cutoff):
    model, meta = load(db, key)
    data = frame(db, meta["dataset"], meta["family"])
    recent = data[(data.day >= CONTRACT["post_days"][0]) & (data.t0 == cutoff)]
    if recent.empty:
        return None
    _, p = score(model, recent[FEATURES].values)
    instant = decision(cutoff)
    batch_id = uuid5(key, instant.isoformat())
    records = sorted(
        (
            identity(name, key, CONTRACT["version"], meta["family"], r.entity_id, instant),
            r.source_id,
            float(prob),
            "REVIEW" if prob >= model["threshold"] else "PASS",
        )
        for r, prob in zip(recent.itertuples(), p, strict=True)
    )
    sha = digest(records)
    with db.transaction(), db.cursor() as cursor:
        db.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s,0))", (name,))
        current = db.execute(
            "SELECT candidate_id,generation FROM ml_control.active WHERE model_id=%s", (name,)
        ).fetchone()
        if not current or current[0] != key:
            raise ValueError("Versión activa modificada")
        prior = db.execute(
            "SELECT payload_hash FROM ml_control.batch_manifest WHERE batch_id=%s", (batch_id,)
        ).fetchone()
        if prior:
            if prior[0] != sha:
                raise ValueError("Contenido de predicción distinto para la misma revisión")
            return str(batch_id)
        db.execute(
            """INSERT INTO ml_control.batch_manifest(batch_id,candidate_id,generation,decision_at,total,payload_hash)
        VALUES(%s,%s,%s,%s,%s,%s)""",
            (batch_id, key, current[1], instant, len(records), sha),
        )
        cursor.executemany(
            """INSERT INTO ml_control.prediction(prediction_id,revision,model_id,candidate_id,source_id,t0,score,decision,feature_snapshot_id,batch_id)
           VALUES(%s,1,%s,%s,%s,%s,%s,%s,%s,%s)""",
            [
                (pid, name, key, source, cutoff, prob, status, meta["dataset"], batch_id)
                for pid, source, prob, status in records
            ],
        )
    return str(batch_id)


def monitor(db, process, stamp):
    cutoff = date.fromisoformat(stamp[:10])
    results = {}
    for name, key in db.execute("SELECT model_id,candidate_id FROM ml_control.active"):
        if process == "M07":
            batch_id = batch(db, name, key, cutoff)
            if batch_id:
                results[name] = batch_id
            continue
        model, meta = load(db, key)
        data = frame(db, meta["dataset"], meta["family"])
        recent = data[(data.day >= CONTRACT["post_days"][0]) & (data.t0 <= cutoff)]
        result = dict(state="INSUFFICIENT_DATA")
        committed = db.execute(
            """SELECT p.source_id,p.score,p.prediction_id,p.revision,k.snapshot_id
          FROM ml_control.prediction p JOIN ml_control.batch_commit k USING(batch_id)
          WHERE p.candidate_id=%s AND p.t0<=%s ORDER BY p.prediction_id,p.revision""",
            (key, cutoff),
        ).fetchall()
        scores = {r[0]: r[1] for r in committed}
        recent = recent[recent.source_id.isin(scores)]
        if process == "M09":
            window = recent[recent.t0.between(cutoff - timedelta(days=6), cutoff)]
            result = drift_report(data, window, model, meta, scores)
        elif process == "M08":
            rows, cohort = weekly(recent, scores, cutoff, CONTRACT["models"][name]["horizon_days"])
            result = evaluate(
                rows,
                rows.source_id.map(scores).to_numpy(dtype=float),
                model["threshold"],
                cohort["coverage"],
                meta["baseline"],
                schema=meta.get("evaluation_schema", 1),
            )
            ref = db.execute(
                "SELECT metrics FROM ml_control.validation WHERE candidate_id=%s AND policy_version=%s AND decision='APPROVED'",
                (key, POLICY["version"]),
            ).fetchone()
            if not ref:
                raise ValueError("Sin línea base aprobada")
            result["evaluation_status"] = result["state"]
            result["state"] = performance(result, ref[0], meta["family"], POLICY)
            result.update(cohort)
            coverage = db.execute(
                """SELECT channel,count(*),count(*) FILTER(WHERE status='DISPUTED')
                FROM ml_control.model_prediction_index WHERE candidate_id=%s AND decision_at<%s
                GROUP BY channel""",
                (key, decision(cutoff + timedelta(days=1))),
            ).fetchall()
            result["prediction_coverage"] = {
                channel: dict(identities=n, disputed=d, excluded_ratio=d / n)
                for channel, n, d in coverage
            }
        else:
            raise ValueError("Proceso desconocido")
        result.update(
            channel="BATCH",
            policy_version=POLICY["version"],
            manifest_sha256=digest(committed).hex(),
            snapshots=sorted({str(r[4]) for r in committed}),
            dataset=meta["dataset"],
            artifact_sha256=meta["artifact"]["sha256"],
        )
        results[name] = persist(db, name, process, stamp, key, result)
    return results
