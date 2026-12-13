"""Prueba técnica G0 de entrenamiento, calibración y restauración con datos aislados."""

import hashlib
import platform
from importlib.metadata import version

import numpy as np
from pe.axiz.pipelines.jobs.python.ml.portable import pack, restore, score
from sklearn.ensemble import RandomForestClassifier
from sklearn.isotonic import IsotonicRegression

from scripts.evidence import ROOT, record


def main() -> None:
    """Entrena un estimador acotado sin intervenir el registro de modelos de negocio."""
    rng = np.random.default_rng(42)
    # Índices de días sintéticos. Se reserva un embargo de 30 días entre tramos.
    x = rng.normal(size=(1024, 4))
    labels = (x[:, 0] + x[:, 1] * 0.5 + rng.normal(size=len(x)) > 1.5).astype(int)
    train, calibration, holdout = slice(0, 512), slice(542, 798), slice(828, 1024)
    model = RandomForestClassifier(n_estimators=12, max_depth=4, random_state=42, n_jobs=1)
    model.fit(x[train], labels[train])
    calibrator = IsotonicRegression(out_of_bounds="clip")
    calibrator.fit(model.predict_proba(x[calibration])[:, 1], labels[calibration])
    reference = model.predict_proba(x[holdout])
    scores = calibrator.predict(reference[:, 1])
    blob = pack(model, calibrator, ["amount", "velocity", "history", "category"])
    digest = hashlib.sha256(blob).hexdigest()
    restored = restore(blob, digest)
    raw, reloaded_scores = score(restored, x[holdout])
    predictions = np.column_stack((1 - raw, raw))
    np.testing.assert_allclose(reference, predictions, rtol=0, atol=1e-12)
    import shap

    explanation = shap.TreeExplainer(model)(x[holdout][:16])
    reconstructed = explanation.base_values + explanation.values.sum(axis=1)
    np.testing.assert_allclose(reference[:16], reconstructed, rtol=0, atol=1e-7)
    np.testing.assert_allclose(scores, reloaded_scores, rtol=0, atol=1e-12)
    if not np.isfinite(scores).all() or (scores < 0).any() or (scores > 1).any():
        raise ValueError("Probabilidades fuera de dominio")
    try:
        restore(blob[:-1], digest)
    except ValueError:
        pass
    else:
        raise RuntimeError("Se aceptó el artefacto truncado")
    evidence = record(
        "smoke-ml",
        {
            "scope": "local_synthetic_estimator",
            "status": "PASS",
            "seed": 42,
            "python": platform.python_version(),
            "versions": {
                p: version(p) for p in ("numpy", "scipy", "scikit-learn", "skops", "shap")
            },
            "holdout_rows": len(scores),
            "format": "skops-numeric-v1",
            "shap_rows": 16,
            "artifact_sha256": digest,
            "max_abs_error": float(np.max(np.abs(reference - predictions))),
            "calibrated_max_abs_error": float(np.max(np.abs(scores - reloaded_scores))),
            "truncated_artifact_rejected": True,
        },
    )
    print("Estimador restaurado y probabilidades verificadas.", evidence.relative_to(ROOT))


if __name__ == "__main__":
    main()
