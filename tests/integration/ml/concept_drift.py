"""Cohortes sintéticas de fraude con la misma población y distinto riesgo condicional."""

import json
from datetime import date, timedelta
from hashlib import sha256

import numpy as np
import pandas as pd
import pytest
from pe.axiz.pipelines.jobs.python.ml import training
from pe.axiz.pipelines.jobs.python.ml.cohort import performance, weekly
from pe.axiz.pipelines.jobs.spark.history import canonical
from pe.axiz.simulators.generator.baseline import Baseline
from pe.axiz.simulators.generator.history import history

pytestmark = pytest.mark.integration


def frame(model):
    observations = []
    for row in history(model):
        if row["family"] != "fraud":
            continue
        canonical(row)
        # Mismo contrato de fechas y features que la lectura de M01.
        day = date.fromisoformat(row["t0"])
        outcome = row["outcome"]
        observations.append(
            dict(
                source_id=row["source_id"],
                entity_id=row["entity_id"],
                family=row["family"],
                day=(day - model.start).days + 728,
                t0=day,
                observed_at=date.fromisoformat(row["observed_at"]),
                available_at=date.fromisoformat(row["available_at"]),
                audit_group=row["audit_group"],
                log_exposure=np.log1p(row["exposure"]),
                activity=row["activity"],
                ratio=row["ratio"],
                anomaly=row["anomaly"],
                label=int(bool(outcome["event_date"])) if outcome["status"] == "FINAL" else None,
                label_available_at=date.fromisoformat(outcome["available_at"]),
            )
        )
    return pd.DataFrame.from_records(observations)


def test_outcome_shift_changes_weekly_performance_without_refit(monkeypatch):
    normal = Baseline(seed=20261213, scale="small", scenario="risk_stress_v1")
    drifted = Baseline(seed=normal.seed, scale=normal.scale, scenario="risk_concept_drift_v1")
    base, changed = frame(normal), frame(drifted)
    pd.testing.assert_frame_equal(base.drop(columns="label"), changed.drop(columns="label"))
    pd.testing.assert_series_equal(
        base.loc[base.day < 565, "label"], changed.loc[changed.day < 565, "label"]
    )
    assert base.loc[base.day >= 565, "label"].ne(changed.loc[changed.day >= 565, "label"]).any()
    blob, metadata = training.fit(base, "fraud")
    digest = sha256(blob).hexdigest()
    model = training.restore(blob, digest)
    test, coverage = training.split(base, "test", 735)
    _, probabilities = training.score(model, test[training.FEATURES].values)
    reference = training.evaluate(
        test, probabilities, model["threshold"], coverage, metadata["baseline"]
    )
    assert performance(reference, reference, "fraud", training.POLICY) == "HEALTHY"

    def forbid_fit(*args, **kwargs):
        pytest.fail("M08 no debe ajustar el modelo")

    monkeypatch.setattr(training, "fit", forbid_fit)
    predictions = []
    for data in (base, changed):
        _, probabilities = training.score(model, data[training.FEATURES].values)
        predictions.append(probabilities)
    np.testing.assert_array_equal(*predictions)
    scores = dict(zip(base.source_id, predictions[0], strict=True))
    evaluated = []
    for weeks in range(19):
        cutoff = normal.start - timedelta(weeks=weeks)
        decision = {}
        sizes = []
        for name, data in (("baseline", base), ("drifted", changed)):
            cohort, counts = weekly(data, scores, cutoff, 30)
            result = training.evaluate(
                cohort,
                [scores[key] for key in cohort.source_id],
                model["threshold"],
                counts["coverage"],
                metadata["baseline"],
            )
            sizes.append(counts)
            decision[name] = performance(result, reference, "fraud", training.POLICY)
        assert sizes[0] == sizes[1]
        if "INSUFFICIENT_DATA" not in decision.values():
            evaluated.append({"cutoff": str(cutoff), **sizes[0], **decision})
    assert len(evaluated) >= 6
    assert any(row["baseline"] == "HEALTHY" and row["drifted"] == "CRITICAL" for row in evaluated)
    assert sha256(blob).hexdigest() == digest
    print(json.dumps(dict(artifact=digest, cohorts=evaluated)))
