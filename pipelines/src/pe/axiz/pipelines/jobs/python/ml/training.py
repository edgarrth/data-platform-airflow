"""M02-M05. Ajuste, calibración y validación sobre fechas y poblaciones distintas."""

import gzip
import hashlib
import json
import os
from contextlib import closing
from datetime import date, timedelta
from importlib.metadata import version
from pathlib import Path
from time import perf_counter
from uuid import NAMESPACE_URL, UUID, uuid5

import numpy as np
import pandas as pd
from psycopg.types.json import Jsonb
from sklearn.ensemble import GradientBoostingClassifier, RandomForestClassifier
from sklearn.isotonic import IsotonicRegression
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import (
    average_precision_score,
    brier_score_loss,
    confusion_matrix,
    log_loss,
    roc_auc_score,
    roc_curve,
)

from ..processing.plans import digest
from .datasets import MODELS, fetch, put, read, storage
from .policies import load_policy
from .portable import pack, restore, score

ROOT = Path(os.getenv("EDEP_ML", "/opt/edep/ml"))
POLICY = load_policy(ROOT / "config")
CONTRACT = json.loads((ROOT / "contracts/risks.json").read_text())
FEATURES = CONTRACT["features"]
ENV = {name: version(name) for name in ("scikit-learn", "numpy", "scipy", "skops", "shap")}


def frame(db, key, family, *, label_dataset=None, include_feature_hash=False):
    refs = read(db, key)
    labels_at_cut = read(db, label_dataset) if label_dataset else refs
    subset = refs.get("families", {}).get(family)
    revised = labels_at_cut.get("families", {}).get(family)
    # Las revisiones de etiquetas anteriores sólo conservan el manifest conjunto.
    if subset and revised:
        features_ref, label_refs = subset["features"], revised["labels"]
    else:
        features_ref, label_refs = refs["features"], labels_at_cut["labels"]
    with closing(storage()) as s3:

        def entities(layer, *, fingerprint=False):
            raw = gzip.decompress(fetch(s3, "ml-artifacts", layer["object"]))
            records = (json.loads(line) for line in raw.splitlines())
            if fingerprint:
                records = (dict(value, feature_sha256=digest(value).hex()) for value in records)
            rows = pd.DataFrame.from_records(records)
            if len(rows) != layer["count"] or rows.source_id.duplicated().any():
                raise ValueError("Grano incorrecto")
            return rows

        features = entities(features_ref, fingerprint=include_feature_hash)
        labels = entities(label_refs)
    expected_features = {
        "source_id",
        "family",
        "entity_id",
        "t0",
        "observed_at",
        "available_at",
        *FEATURES,
    }
    if include_feature_hash:
        expected_features.add("feature_sha256")
    if set(features.columns) != expected_features or set(labels.columns) != {
        "source_id",
        "label",
        "audit_group",
        "label_available_at",
    }:
        raise ValueError("Contrato de ML divergente")
    data = features.merge(labels, on="source_id", validate="one_to_one")
    if len(data) != len(features) or len(data) != len(labels):
        raise ValueError("Identificadores sin correspondencia")
    data = data[data.family == family].copy()
    for name in ("t0", "observed_at", "available_at", "label_available_at"):
        data[name] = data[name].map(date.fromisoformat)
    if (
        data.empty
        or (data.observed_at > data.available_at).any()
        or (data.available_at > data.t0).any()
        or data.duplicated(["entity_id", "t0"]).any()
        or not np.isfinite(data[FEATURES].values).all()
    ):
        raise ValueError("Fuga temporal o datos de entrada inválidos")
    horizon = CONTRACT["models"][MODELS[family]]["horizon_days"]
    if (data.t0 + timedelta(days=horizon) > data.label_available_at).any():
        raise ValueError("Etiqueta prematura")
    data["day"] = (data.t0 - data.t0.min()).map(lambda d: d.days)
    return data


def split(data, segment, boundary):
    start, end = CONTRACT[segment + "_days"]
    eligible = data[(data.day >= start) & (data.day < end)]
    deadline = data.t0.min() + timedelta(days=boundary)
    if eligible.empty or (eligible.label_available_at >= deadline).any():
        raise ValueError("Embargo temporal insuficiente")
    rows = eligible[eligible.label.notna()]
    return rows, len(rows) / len(eligible)


def support(y, coverage):
    return (
        len(y) >= POLICY["min_observations"]
        and min(int(sum(y)), int(len(y) - sum(y))) >= POLICY["min_class"]
        and coverage >= POLICY["min_coverage"]
    )


def classification(y, p, t):
    tn, fp, fn, tp = map(int, confusion_matrix(y, p >= t, labels=[0, 1]).ravel())

    def ratio(a, b):
        return a / b if b else None

    return dict(
        tp=tp,
        fp=fp,
        tn=tn,
        fn=fn,
        recall=ratio(tp, tp + fn),
        precision=ratio(tp, tp + fp),
        fpr=ratio(fp, fp + tn),
        f1=ratio(2 * tp, 2 * tp + fp + fn),
        accuracy=(tn + tp) / len(y),
    )


def calibration_curve(labels, scores):
    """Intervalos [i/10, (i+1)/10), incluido el extremo 1 en el décimo."""
    bin_id = np.searchsorted(np.arange(1, 10) / 10, scores, side="right")
    result = []
    for i in range(10):
        mask = bin_id == i
        n = int(mask.sum())
        result.append(
            dict(
                lower=i / 10,
                upper=(i + 1) / 10,
                count=n,
                mean_score=float(scores[mask].mean()) if n else None,
                observed_rate=float(labels[mask].mean()) if n else None,
            )
        )
    return result


def evaluate(rows, p, threshold, coverage, baseline, *, schema=2):
    if schema not in (1, 2):
        raise ValueError("Versión de evaluación desconocida")
    if not rows.label.isin([0, 1]).all():
        raise ValueError("Etiqueta no binaria")
    y = rows.label.to_numpy(dtype=int)
    p = np.asarray(p, dtype=float)
    if p.shape != y.shape or not np.isfinite(p).all() or not np.all((p >= 0) & (p <= 1)):
        raise ValueError("Predicciones inválidas")
    if not support(y, coverage):
        return dict(state="INSUFFICIENT_DATA", count=len(y), coverage=coverage)
    auc = float(roc_auc_score(y, p))
    fpr, tpr, _ = roc_curve(y, p)
    groups = {}
    for name in sorted(set(rows.audit_group)):
        mask = (rows.audit_group == name).to_numpy()
        if sum(mask) >= POLICY["min_group"] and support(y[mask], 1):
            groups[name] = classification(y[mask], p[mask], threshold)
    rates = [g["recall"] for g in groups.values()]
    return dict(
        state="EVALUATED",
        count=len(y),
        positive_count=int(y.sum()),
        coverage=coverage,
        prevalence=float(y.mean()),
        auc=auc,
        gini=2 * auc - 1,
        ks=float(max(tpr - fpr)),
        ap=float(average_precision_score(y, p)),
        **(
            {
                "calibration": calibration_curve(y, p),
                "decision_rate": float(np.mean(p >= threshold)),
            }
            if schema == 2
            else {}
        ),
        brier=float(brier_score_loss(y, p)),
        baseline_brier=float(brier_score_loss(y, np.full(len(y), baseline))),
        log_loss=float(log_loss(y, np.clip(p, 1e-10, 1 - 1e-10))),
        groups=groups,
        tpr_gap=max(rates) - min(rates) if len(rates) >= 2 else None,
        threshold=threshold,
        **classification(y, p, threshold),
    )


def distribution(values, edges=None):
    if edges is None:
        edges = np.unique(np.quantile(values, np.arange(1, 10) / 10)).tolist()
    counts = np.bincount(np.searchsorted(edges, values, side="left"), minlength=len(edges) + 1)
    return dict(edges=edges, counts=counts.tolist())


def select_forest(x, y, cx, cy):
    """Selección acotada en calibración. M05 conserva el holdout independiente."""
    trials = []
    winner = None
    for trees, depth, leaf in ((32, 6, 12), (96, 5, 25), (128, 8, 25)):
        model = RandomForestClassifier(
            n_estimators=trees,
            max_depth=depth,
            min_samples_leaf=leaf,
            n_jobs=1,
            random_state=42,
            class_weight="balanced",
        )
        model.fit(x, y)
        raw = model.predict_proba(cx)[:, 1]
        calibrator = IsotonicRegression(out_of_bounds="clip").fit(raw, cy)
        scores = calibrator.predict(raw)
        for t in POLICY["candidate_thresholds"]:
            metrics = classification(cy, scores, t)
            feasible = metrics["fpr"] <= POLICY["max_fpr"]
            recall = metrics["recall"]
            rank = (
                feasible,
                recall >= POLICY["fraud_recall"],
                recall if feasible else -metrics["fpr"],
                metrics["f1"],
                -trees,
                t,
            )
            trials.append(dict(trees=trees, depth=depth, leaf=leaf, threshold=t, **metrics))
            if winner is None or rank > winner[0]:
                winner = rank, model, calibrator, t, len(trials) - 1
    _, model, calibrator, threshold, index = winner
    return model, calibrator, threshold, dict(trials=trials, selected=index)


def fit(data, family):
    train, coverage = split(data, "training", CONTRACT["calibration_days"][0])
    cal, cal_coverage = split(data, "calibration", CONTRACT["test_days"][0])
    if not support(train.label, coverage) or not support(cal.label, cal_coverage):
        raise ValueError("INSUFFICIENT_DATA")
    model = {
        "credit": LogisticRegression(max_iter=500, random_state=42),
        "fraud": None,
        "merchant": GradientBoostingClassifier(n_estimators=32, max_depth=3, random_state=42),
    }[family]
    x = train[FEATURES].values
    y = train.label.to_numpy(dtype=int)
    cx = cal[FEATURES].values
    cy = cal.label.to_numpy(dtype=int)
    selection = {}
    if family == "fraud":
        model, calibrator, threshold, selection = select_forest(x, y, cx, cy)
    else:
        model.fit(x, y)
        calibrator = IsotonicRegression(out_of_bounds="clip").fit(model.predict_proba(cx)[:, 1], cy)

        def utility(t):
            values = classification(cy, scores, t)
            return (values["fpr"] <= POLICY["max_fpr"], values["f1"] or 0, t)

    raw = model.predict_proba(cx)[:, 1]
    scores = calibrator.predict(raw)
    if family != "fraud":
        threshold = max(POLICY["candidate_thresholds"], key=utility)
    blob = pack(model, calibrator, FEATURES, threshold)
    portable = restore(blob, hashlib.sha256(blob).hexdigest())
    a, b = score(portable, cx)
    np.testing.assert_allclose(a, raw, rtol=0, atol=1e-10)
    np.testing.assert_allclose(b, scores, rtol=0, atol=1e-9)
    return blob, dict(
        family=family,
        evaluation_schema=2,
        policy=POLICY,
        environment=ENV,
        contract=CONTRACT,
        threshold=threshold,
        selection=selection,
        score_distribution=distribution(calibrator.predict(model.predict_proba(x)[:, 1])),
        training_rows=len(train),
        calibration_rows=len(cal),
        baseline=float(train.label.mean()),
        train_end=str(train.t0.max()),
        calibration_end=str(cal.t0.max()),
        distributions={col: distribution(train[col].values) for col in FEATURES},
    )


def train(db, family, dataset, run):
    if not db.execute(
        "SELECT 1 FROM ml_control.dataset WHERE dataset_id=%s AND step='M01'", (dataset,)
    ).fetchone():
        raise ValueError("Se requiere un corte M01 confirmado")
    key = uuid5(NAMESPACE_URL, f"{family}/{dataset}/{run}")
    db.execute("SELECT pg_advisory_lock(hashtextextended(%s,0))", (str(key),))
    if db.execute("SELECT 1 FROM ml_control.candidate WHERE candidate_id=%s", (key,)).fetchone():
        return str(key)
    data = frame(db, dataset, family)
    blob, manifest = fit(data, family)
    name = MODELS[family]
    with closing(storage()) as s3:
        ref = put(s3, "ml-artifacts", f"{name}/{key}", blob, "model.skops")
        manifest.update(artifact=ref, dataset=str(dataset), candidate=str(key))
        manifest["manifest_object"] = put(
            s3,
            "ml-artifacts",
            f"{name}/{key}",
            json.dumps(manifest, sort_keys=True).encode(),
            "manifest.json",
        )
    db.execute(
        """INSERT INTO ml_control.candidate(candidate_id,model_id,dataset_id,trainer,artifact_key,sha256,manifest)
      VALUES(%s,%s,%s,current_user,%s,%s,%s)""",
        (key, name, dataset, ref["key"], bytes.fromhex(ref["sha256"]), Jsonb(manifest)),
    )
    return str(key)


def load(db, key):
    row = db.execute(
        "SELECT model_id,dataset_id,artifact_key,sha256,manifest FROM ml_control.candidate WHERE candidate_id=%s",
        (key,),
    ).fetchone()
    if not row:
        raise ValueError("Candidato inexistente")
    name, dataset, path, sha, manifest = row
    if (
        manifest["contract"] != CONTRACT
        or manifest["environment"] != ENV
        or manifest["policy"] != POLICY
        or manifest["artifact"]["key"] != path
        or manifest["artifact"]["sha256"] != sha.hex()
        or manifest["dataset"] != str(dataset)
        or path != f"{name}/{key}/{sha.hex()}/model.skops"
    ):
        raise ValueError("Firma o entorno no compatibles")
    with closing(storage()) as s3:
        frozen = json.loads(fetch(s3, "ml-artifacts", manifest["manifest_object"]))
        if frozen != {k: v for k, v in manifest.items() if k != "manifest_object"}:
            raise ValueError("Manifest del candidato modificado")
        model = restore(fetch(s3, "ml-artifacts", manifest["artifact"]), sha.hex())
    if model["features"] != FEATURES or manifest["threshold"] != model["threshold"]:
        raise ValueError("Firma de inferencia divergente")
    return model, manifest


def validate(db, key):
    model, manifest = load(db, key)
    family = manifest["family"]
    data = frame(db, manifest["dataset"], family)
    rows, coverage = split(data, "test", 735)
    start = perf_counter()
    _, pred = score(model, rows[FEATURES].values)
    latency = (perf_counter() - start) * 1000 / max(len(rows), 1)
    metrics = evaluate(
        rows,
        pred,
        model["threshold"],
        coverage,
        manifest["baseline"],
        schema=manifest.get("evaluation_schema", 1),
    )
    metrics.update(
        latency_ms_per_row=latency,
        window_start=str(rows.t0.min()),
        window_end=str(rows.t0.max()),
        digest=digest(manifest).hex(),
    )
    decision = "NOT_EVALUABLE"
    if metrics["state"] == "EVALUATED" and metrics["tpr_gap"] is not None:
        ranking = (
            metrics["auc"] >= POLICY["min_auc"]
            if family != "fraud"
            else (
                metrics["ap"] >= metrics["prevalence"] + POLICY["ap_margin"]
                and metrics["recall"] >= POLICY["fraud_recall"]
                and metrics["fpr"] <= POLICY["max_fpr"]
            )
        )
        passed = (
            ranking
            and metrics["brier"] <= metrics["baseline_brier"]
            and latency <= POLICY["max_latency_ms_per_row"]
            and metrics["tpr_gap"] <= POLICY["max_tpr_gap"]
        )
        decision = "APPROVED" if passed else "REJECTED"
    validation = uuid5(UUID(str(key)), POLICY["version"])
    db.execute(
        """INSERT INTO ml_control.validation(validation_id,candidate_id,decision,policy_version,metrics)
       VALUES(%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
        (validation, key, decision, POLICY["version"], Jsonb(metrics)),
    )
    return str(validation)
