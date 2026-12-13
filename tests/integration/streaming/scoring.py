"""Paridad de la función usada por Risk con un bosque de prueba sin publicar ni activar."""

import hashlib
from uuid import uuid4

import numpy as np
from pe.axiz.pipelines.jobs.python.ml.portable import pack, restore
from pe.axiz.pipelines.jobs.python.streaming import predictions
from sklearn.ensemble import RandomForestClassifier
from sklearn.isotonic import IsotonicRegression

from pipelines.jobs.flink.live import prediction


def run():
    rng = np.random.default_rng(42)
    x = rng.normal(size=(1000, 4))
    y = (x[:, 0] + x[:, 1] ** 2 > x[:, 2] + 0.4).astype(int)
    forest = RandomForestClassifier(n_estimators=20, max_depth=6, random_state=45).fit(
        x[:500], y[:500]
    )
    cal = IsotonicRegression(out_of_bounds="clip").fit(
        forest.predict_proba(x[500:750])[:, 1], y[500:750]
    )
    threshold = 0.45
    data = pack(forest, cal, ["log_exposure", "activity", "ratio", "anomaly"], threshold)
    sha = hashlib.sha256(data).hexdigest()
    model = restore(data, sha)
    ref = dict(
        day="2026-01-01",
        feature_hash="c" * 64,
        available_at="2025-12-31T18:00:00Z",
        feature_event_time="2025-12-31T16:00:00Z",
    )
    release = dict(
        model=model,
        features={"test": ref},
        model_version=str(uuid4()),
        artifact_sha256=sha,
        threshold=threshold,
        threshold_version="1",
        feature_contract="1",
        feature_snapshot_id=str(uuid4()),
    )
    assigned = dict(
        candidate=release["model_version"],
        dataset=release["feature_snapshot_id"],
        hash=sha,
        contract="1",
        threshold=threshold,
        threshold_version="1",
    )
    event = dict(occurred_at="2026-01-01T11:00:00-05:00", transaction_id="test")
    results = []
    for row in x[750:]:
        ref["vector"] = row.tolist()
        output = prediction(event, release)
        assert predictions.validate(dict(event, **output), assigned) == output["prediction_id"]
        results.append(output["score"])
    expected = cal.predict(forest.predict_proba(x[750:])[:, 1])
    np.testing.assert_allclose(results, expected, rtol=0, atol=float(predictions.EPSILON))
    assert np.array_equal(expected >= threshold, np.array(results) >= threshold)
    ref["available_at"] = "2026-01-01T16:00:01Z"
    assert prediction(event, release)["reason_code"] == "FUTURE_REFERENCE"
    assert prediction(event, None)["score"] is None
    for change in (
        dict(decision_at="2026-01-01T16:00:01Z"),
        dict(artifact_sha256="a" * 64),
        dict(threshold=0.9),
        dict(feature_snapshot_id=str(uuid4())),
        dict(feature_hash="xxx"),
    ):
        try:
            predictions.validate(event | output | change, assigned)
        except ValueError:
            continue
        raise AssertionError("Se aceptó una firma inválida")
    print(
        "PASS",
        len(results),
        predictions.POLICY,
        "max_error",
        float(np.max(abs(expected - results))),
    )


if __name__ == "__main__":
    run()
