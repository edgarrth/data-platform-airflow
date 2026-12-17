"""Publicación CAS y evaluaciones sobre scores históricos inmutables."""

from datetime import UTC, date, datetime, timedelta
from uuid import UUID, uuid5

import numpy as np
from psycopg.types.json import Jsonb

from ..processing.plans import digest
from ..streaming.predictions import MODEL as REALTIME_MODEL
from . import realtime_evaluation
from .cohort import decision, identity, observed_scores, performance, weekly
from .portable import score
from .risk_aggregates import exposure_components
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


def drift_report(data, window, model, meta):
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
    measurements["score"] = stability(baseline, window.prediction_score.values)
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


def persist(
    db, name, process, stamp, key, result, *, label_release=None, positions=None, realtime=None
):
    instant = datetime.fromisoformat(stamp)
    if not instant.tzinfo:
        raise ValueError("Falta zona horaria del corte")
    as_of = instant.astimezone(UTC).isoformat()
    identity = (name, process, stamp, key)
    with db.transaction():
        db.execute(
            "SELECT pg_advisory_xact_lock(hashtextextended(%s,0))",
            (f"ml-evaluation:{name}:{process}:{as_of}:{key}",),
        )
        existing = db.execute(
            """SELECT revision,previous_revision,result FROM ml_control.evaluation
            WHERE model_id=%s AND process=%s AND as_of=%s AND candidate_id=%s
              AND label_release_id IS NOT DISTINCT FROM %s""",
            (*identity, label_release),
        ).fetchone()
        if existing:
            revision, parent, persisted = existing
        else:
            parent = db.execute(
                """SELECT max(revision) FROM ml_control.evaluation
                WHERE model_id=%s AND process=%s AND as_of=%s AND candidate_id=%s""",
                identity,
            ).fetchone()[0]
            if parent and not label_release:
                raise ValueError("Una revisión requiere una nueva versión de etiquetas")
            revision = (parent or 0) + 1
            persisted = db.execute(
                """INSERT INTO ml_control.evaluation(model_id,process,as_of,candidate_id,
                    result,revision,previous_revision,label_release_id)
                VALUES(%s,%s,%s,%s,%s,%s,%s,%s) RETURNING result""",
                (*identity, Jsonb(result), revision, parent, label_release),
            ).fetchone()[0]
        if persisted != result:
            raise ValueError("Ya existe una evaluación con distinta cohorte para este corte")
        if positions is not None:
            fingerprint = result["manifest_sha256"]
            db.execute(
                """INSERT INTO ml_control.evaluation_input(candidate_id,as_of,model_id,positions,manifest_sha256,realtime_positions)
                   VALUES(%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
                (
                    key,
                    stamp,
                    name,
                    Jsonb(positions),
                    fingerprint,
                    Jsonb(realtime) if realtime is not None else None,
                ),
            )
            frozen = db.execute(
                """SELECT positions,manifest_sha256,realtime_positions FROM ml_control.evaluation_input
                   WHERE candidate_id=%s AND as_of=%s""",
                (key, stamp),
            ).fetchone()
            if frozen != (positions, fingerprint, realtime):
                raise ValueError("La selección comprometida de predicciones cambió")
        event = uuid5(key, process + "/" + as_of + (f"/{revision}" if revision > 1 else ""))
        payload = dict(
            candidate_id=str(key),
            process=process,
            as_of=as_of,
            state=result["state"],
            result_sha256=digest(result).hex(),
        )
        if label_release:
            payload.update(
                label_release_id=str(label_release),
                evaluation_revision=revision,
                previous_evaluation_revision=parent,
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


def committed_scores(db, key, cutoff, stamp=None):
    frozen = None
    if stamp is not None:
        frozen = db.execute(
            """SELECT positions,manifest_sha256 FROM ml_control.evaluation_input
               WHERE candidate_id=%s AND as_of=%s""",
            (key, stamp),
        ).fetchone()
    if frozen is not None:
        rows = db.execute(
            """SELECT p.source_id,p.score,p.prediction_id,p.revision,k.snapshot_id,p.t0
               FROM ml_control.prediction p JOIN ml_control.batch_commit k USING(batch_id)
               JOIN jsonb_to_recordset(%s) f(prediction_id text,revision bigint)
                    USING(prediction_id,revision)
               WHERE p.candidate_id=%s AND p.t0<=%s ORDER BY p.prediction_id""",
            (Jsonb(frozen[0]), key, cutoff),
        ).fetchall()
        if len(rows) != len(frozen[0]) or digest([row[:5] for row in rows]).hex() != frozen[1]:
            raise ValueError("No coincide el conjunto comprometido de predicciones")
        return rows
    return db.execute(
        """SELECT DISTINCT ON (p.prediction_id)
                  p.source_id,p.score,p.prediction_id,p.revision,k.snapshot_id,p.t0
           FROM ml_control.prediction p JOIN ml_control.batch_commit k USING(batch_id)
           WHERE p.candidate_id=%s AND p.t0<=%s AND k.committed_at<=coalesce(
               (SELECT min(recorded_at) FROM ml_control.evaluation
                WHERE candidate_id=p.candidate_id AND process='M08' AND as_of=%s),
               statement_timestamp())
           ORDER BY p.prediction_id,p.revision DESC""",
        (key, cutoff, stamp),
    ).fetchall()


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
    versions = db.execute("SELECT model_id,candidate_id FROM ml_control.active").fetchall()
    active = dict(versions)
    if process == "M08":
        versions.extend(
            db.execute(
                """SELECT DISTINCT a.model_id,a.candidate_id
               FROM ml_control.activation a
               JOIN ml_control.active current USING(model_id)
               WHERE a.candidate_id<>current.candidate_id AND EXISTS (
                   SELECT 1 FROM ml_control.model_prediction_index p
                   WHERE p.candidate_id=a.candidate_id AND
                     (p.snapshot_id IS NOT NULL OR p.status='DISPUTED') AND p.decision_at<=%s
               ) ORDER BY a.model_id,a.candidate_id""",
                (stamp,),
            ).fetchall()
        )
    for name, key in versions:
        if process == "M07":
            batch_id = batch(db, name, key, cutoff)
            if batch_id:
                results[name] = batch_id
            continue
        model, meta = load(db, key)
        labels = (
            db.execute(
                """SELECT release_id,label_dataset_id,available_at,approved_at FROM ml_control.label_release
                WHERE base_dataset_id=%s AND available_at<=%s ORDER BY available_at DESC LIMIT 1""",
                (meta["dataset"], stamp),
            ).fetchone()
            if process == "M08"
            else None
        )
        data = frame(
            db,
            meta["dataset"],
            meta["family"],
            label_dataset=labels[1] if labels else None,
            include_feature_hash=process == "M08" and name == REALTIME_MODEL,
        )
        recent = data[(data.day >= CONTRACT["post_days"][0]) & (data.t0 <= cutoff)]
        result = dict(state="INSUFFICIENT_DATA")
        realtime = None
        committed = committed_scores(db, key, cutoff, stamp if process == "M08" else None)
        recent = observed_scores(recent, committed)
        if process == "M09":
            window = recent[recent.t0.between(cutoff - timedelta(days=6), cutoff)]
            result = drift_report(data, window, model, meta)
        elif process == "M08":
            horizon = CONTRACT["models"][name]["horizon_days"]
            rows, cohort = weekly(recent, recent.source_id, cutoff, horizon)
            result = evaluate(
                rows,
                rows.prediction_score.to_numpy(dtype=float),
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
            saved = db.execute(
                """SELECT result FROM ml_control.evaluation WHERE candidate_id=%s AND process='M08'
                   AND as_of=%s AND label_release_id IS NOT DISTINCT FROM %s""",
                (key, stamp, labels[0] if labels else None),
            ).fetchone()
            if saved is None or "risk_totals" in saved[0]:
                result["risk_totals"] = exposure_components(
                    rows, model["threshold"], meta["family"]
                )
            if name == REALTIME_MODEL:
                realtime = realtime_evaluation.selection(db, key, stamp, horizon)
                if realtime is not None:
                    result["realtime_performance"] = realtime_evaluation.measure(
                        data,
                        realtime,
                        stamp,
                        horizon,
                        model,
                        meta,
                        ref[0],
                        include_totals=saved is None
                        or "risk_totals" in saved[0].get("realtime_performance", {}),
                    )
            prior_coverage = db.execute(
                """SELECT result->'prediction_coverage' FROM ml_control.evaluation
                   WHERE candidate_id=%s AND process='M08' AND as_of=%s ORDER BY revision LIMIT 1""",
                (key, stamp),
            ).fetchone()
            if prior_coverage and prior_coverage[0] is not None:
                result["prediction_coverage"] = prior_coverage[0]
            else:
                result["prediction_coverage"] = {}
                if committed:
                    result["prediction_coverage"]["BATCH"] = dict(
                        identities=len(committed), disputed=0, excluded_ratio=0.0
                    )
                if realtime:
                    total = len(realtime)
                    disputed = sum(row["status"] == "DISPUTED" for row in realtime)
                    result["prediction_coverage"]["REALTIME"] = dict(
                        identities=total, disputed=disputed, excluded_ratio=disputed / total
                    )
        else:
            raise ValueError("Proceso desconocido")
        result.update(
            channel="BATCH",
            policy_version=POLICY["version"],
            manifest_sha256=digest([row[:5] for row in committed]).hex(),
            snapshots=sorted({str(r[4]) for r in committed}),
            dataset=meta["dataset"],
            artifact_sha256=meta["artifact"]["sha256"],
        )
        if labels:
            result.update(
                label_version=str(labels[0]),
                label_version_available_at=labels[2].isoformat(),
                label_version_approved_at=labels[3].isoformat(),
            )
        result_key = name if active[name] == key else f"{name}/{key}"
        results[result_key] = persist(
            db,
            name,
            process,
            stamp,
            key,
            result,
            label_release=labels[0] if labels else None,
            positions=[dict(prediction_id=row[2], revision=row[3]) for row in committed]
            if process == "M08"
            else None,
            realtime=realtime,
        )
    return results
