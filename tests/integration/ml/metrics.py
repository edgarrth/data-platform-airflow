"""Comprobaciones negativas del corte temporal y de la evaluación sin reentrenamiento."""

from datetime import date, timedelta
from unittest.mock import Mock
from uuid import uuid4

import numpy as np
import pandas as pd
import pytest
from pe.axiz.pipelines.jobs.python.ml.lifecycle import activate, psi
from pe.axiz.pipelines.jobs.python.ml.training import distribution, evaluate, split
from pe.axiz.pipelines.jobs.spark.history import canonical
from pe.axiz.simulators.generator.baseline import Baseline
from pe.axiz.simulators.generator.history import history

pytestmark = pytest.mark.integration


def test_missing_values_do_not_fall_into_highest_bin():
    from pe.axiz.pipelines.jobs.python.ml.lifecycle import stability

    baseline = distribution(np.arange(120))
    actual = stability(baseline, np.append(np.arange(120), np.nan))
    assert actual["observed"] == baseline["counts"]
    assert actual["null_count"] == 1 and actual["null_rate"] == pytest.approx(1 / 121)
    assert actual["psi"] > 0
    with pytest.raises(ValueError, match="soporte"):
        stability(baseline, [np.nan])


def test_selection_uses_frozen_thresholds_only():
    from pe.axiz.pipelines.jobs.python.ml.training import POLICY, select_forest

    x = np.arange(500).reshape(250, 2)
    y = (x[:, 0] > 300).astype(int)
    _, _, selected, audit = select_forest(x, y, x, y)
    assert len(audit["trials"]) == len(POLICY["candidate_thresholds"]) * 3
    chosen = audit["trials"][audit["selected"]]
    assert chosen["threshold"] == selected and selected in POLICY["candidate_thresholds"]
    assert chosen["fpr"] <= POLICY["max_fpr"] and chosen["recall"] >= POLICY["fraud_recall"]


def test_canonical_rejects_leakage():
    row = next(history(Baseline()))
    canonical(row)
    with pytest.raises(ValueError):
        canonical(row | dict(available_at="2099-01-01"))
    with pytest.raises(ValueError):
        canonical(row | dict(outcome=row["outcome"] | dict(available_at=row["t0"])))


def test_embargo_and_coverage():
    start = date(2024, 1, 1)
    rows = pd.DataFrame(
        [
            dict(
                day=d,
                t0=start + timedelta(days=d),
                label_available_at=start + timedelta(days=d + 90),
                label=None if d == 0 else 1,
            )
            for d in (0, 7, 229, 230, 330, 365, 500)
        ]
    )
    train, coverage = split(rows, "training", 330)
    assert train.day.tolist() == [7, 229] and coverage == pytest.approx(2 / 3)
    with pytest.raises(ValueError):
        split(rows, "training", 319)
    assert split(rows, "calibration", 500)[0].day.tolist() == [330, 365]


def cohort():
    return pd.DataFrame({"label": [0, 1] * 120, "audit_group": ["a"] * 120 + ["b"] * 120})


@pytest.mark.parametrize("positive,coverage", [(10, 1), (240, 1), (0, 1), (120, 0.89)])
def test_insufficient(positive, coverage):
    rows = cohort()
    rows["label"] = [1] * positive + [0] * (len(rows) - positive)
    result = evaluate(rows, np.zeros(len(rows)), 0.5, coverage, 0.5)
    assert result["state"] == "INSUFFICIENT_DATA"
    for field in (
        "auc",
        "ap",
        "gini",
        "ks",
        "precision",
        "recall",
        "fpr",
        "f1",
        "brier",
        "log_loss",
        "tn",
        "tp",
        "fn",
        "fp",
        "calibration",
        "accuracy",
        "decision_rate",
    ):
        assert result.get(field) is None


def test_metrics_and_invalid_scores():
    rows = cohort()
    scores = rows.label.to_numpy(dtype=float)
    stats = evaluate(rows, scores, 0.5, 1, 0.5)
    assert stats["auc"] == stats["ap"] == stats["ks"] == 1
    assert stats["brier"] == stats["tpr_gap"] == 0
    scores[0] = np.nan
    with pytest.raises(ValueError):
        evaluate(rows, scores, 0.5, 1, 0.5)


def test_psi_keeps_training_bins():
    values = np.arange(100)
    baseline = distribution(values)
    assert psi(baseline, values) == 0
    assert psi(baseline, values + 500) > 0.25
    assert sum(baseline["counts"]) == 100


def test_unknown_approval_cannot_publish():
    db = Mock()
    from contextlib import nullcontext

    db.transaction.return_value = nullcontext()
    db.execute.return_value.fetchone.return_value = None
    with pytest.raises(PermissionError):
        activate(db, str(uuid4()))
    assert db.execute.call_count == 1


def test_identity_normalizes_zone_and_freezes_version():
    from datetime import UTC, datetime

    from pe.axiz.pipelines.jobs.python.ml.cohort import decision, identity

    instant = decision(date(2025, 11, 30))
    assert instant == datetime(2025, 11, 30, 8, tzinfo=UTC)

    def make(key, at):
        return identity("model", key, "1.0.0", "credit", "A", at)

    assert make("1", instant) == make("1", datetime.fromisoformat("2025-11-30T03:00:00-05:00"))
    assert make("1", instant) != make("2", instant)
    assert make("1", instant) != make("1", instant + timedelta(days=1))
    with pytest.raises(ValueError):
        make("1", instant.replace(tzinfo=None))


def test_mature_week_only_and_censored_denominator():
    from pe.axiz.pipelines.jobs.python.ml.cohort import weekly

    end = date(2025, 11, 30)
    cutoff = end + timedelta(days=90)
    frame = pd.DataFrame(
        [
            dict(
                source_id=str(i),
                t0=end + timedelta(days=i),
                label_available_at=cutoff + timedelta(days=int(i == 0)),
                label=None if i == -1 else 0,
            )
            for i in range(-8, 3)
        ]
    )
    observed, counts = weekly(frame, dict.fromkeys(frame.source_id, 0.5), cutoff, 90)
    assert counts["eligible"] == 7 and counts["pending"] == 2
    assert counts["coverage"] == pytest.approx(5 / 7)
    assert set(observed.source_id) == {"-6", "-5", "-4", "-3", "-2"}


def test_stored_score_matches_source_and_decision_day():
    from pe.axiz.pipelines.jobs.python.ml.cohort import observed_scores

    first = date(2025, 11, 30)
    second = first + timedelta(days=1)
    third = second + timedelta(days=1)
    rows = pd.DataFrame({"source_id": ["entity", "entity", "entity"], "t0": [first, second, third]})
    predictions = [
        ("entity", 0.1, "score1", 1, 17, first),
        ("entity", 0.9, "score2", 1, 18, second),
    ]
    observed = observed_scores(rows, predictions)
    assert observed.t0.tolist() == [first, second]
    assert observed.prediction_score.tolist() == [0.1, 0.9]
    with pytest.raises(ValueError, match="misma observación"):
        observed_scores(rows, [*predictions, ("entity", 0.3, "other", 1, 18, second)])


def test_healthy_degraded_and_insufficient_are_distinct():
    from pe.axiz.pipelines.jobs.python.ml.cohort import performance
    from pe.axiz.pipelines.jobs.python.ml.training import POLICY

    ref = dict(auc=0.85)
    base = dict(state="EVALUATED", auc=0.84, brier=0.05, baseline_brier=0.07)
    for delta, expected in (
        ({}, "HEALTHY"),
        ({"auc": 0.77}, "DEGRADED"),
        ({"auc": 0.6}, "CRITICAL"),
        ({"state": "INSUFFICIENT_DATA"}, "INSUFFICIENT_DATA"),
    ):
        assert performance(base | delta, ref, "credit", POLICY) == expected


def test_stress_preserves_observations_and_censoring():
    base = Baseline()
    scenario = Baseline(scenario="risk_stress_v1")
    assert scenario.identity != base.identity
    outcomes = [0, 0]
    for original, alternate in zip(history(base), history(scenario), strict=True):
        if original["family"] == "fraud":
            for i, record in enumerate([original, alternate]):
                outcomes[i] += bool(record["outcome"].pop("event_date"))
        assert original == alternate
    assert outcomes[1] > outcomes[0] > 0


def test_independent_oracle_and_calibration_edges():
    from pe.axiz.pipelines.jobs.python.ml.training import POLICY

    from tests.integration.ml.metric_oracle import check, verify_decision

    frame = cohort()
    scores = np.tile([0.0, 0.25, 0.5, 0.5, 0.75, 1.0, 0.1, 0.9], 30)
    observed = evaluate(frame, scores, 0.5, 1, 0.5)
    check(frame.label.tolist(), scores.tolist(), 0.5, observed)
    old = evaluate(frame, scores, 0.5, 1, 0.5, schema=1)
    assert old == {k: v for k, v in observed.items() if k not in ("calibration", "decision_rate")}
    assert observed["calibration"][1]["count"] == 30
    assert observed["calibration"][9]["count"] == 60
    assert observed["calibration"][3]["mean_score"] is None
    perfect = frame.label.astype(float).to_numpy()
    measured = evaluate(frame, perfect, 0.5, 1, 0.5) | {"latency_ms_per_row": 0.1}
    spec = dict(policy=POLICY, family="fraud", threshold=0.5, baseline=0.5)

    def verify(stats, decision):
        verify_decision(frame, perfect.tolist(), 0.5, 1, spec, stats, decision)

    verify(measured, "APPROVED")
    verify(measured | {"latency_ms_per_row": POLICY["max_latency_ms_per_row"] + 1}, "REJECTED")
    with pytest.raises(ValueError, match="Decisión"):
        verify(measured, "REJECTED")
    with pytest.raises(ValueError, match="referencia"):
        verify(measured | {"baseline_brier": 0.1}, "APPROVED")
    observed["calibration"][1]["count"] += 1
    with pytest.raises(ValueError, match="divergente"):
        check(frame.label.tolist(), scores.tolist(), 0.5, observed)
    frame.loc[0, "label"] = 2
    with pytest.raises(ValueError, match="binaria"):
        evaluate(frame, scores, 0.5, 1, 0.5)
