"""Artefacto numérico. Sin pickle, constructores externos ni índices de árbol nativos."""

import hashlib
import json
import math
from io import BytesIO
from zipfile import ZipFile

import numpy as np
import skops.io as sio


def pack(model, calibrator, features, threshold=0.5):
    from sklearn.ensemble import GradientBoostingClassifier, RandomForestClassifier
    from sklearn.linear_model import LogisticRegression

    if list(model.classes_) != [0, 1] or model.n_features_in_ != len(features):
        raise ValueError("Sólo clasificadores binarios con firma explícita")
    payload = dict(
        version=1,
        features=list(features),
        threshold=threshold,
        calibration=[calibrator.X_thresholds_.tolist(), calibrator.y_thresholds_.tolist()],
    )
    if isinstance(model, LogisticRegression):
        payload.update(
            kind="logit", weights=model.coef_[0].tolist(), bias=float(model.intercept_[0])
        )
    else:
        forest = isinstance(model, RandomForestClassifier)
        if not forest and not isinstance(model, GradientBoostingClassifier):
            raise ValueError("Estimador no autorizado")
        if not forest and (model.loss != "log_loss" or model.init is not None):
            raise ValueError("Configuración no soportada")
        trees = []
        for estimator in np.asarray(model.estimators_, dtype=object).ravel():
            tree = estimator.tree_
            nodes = []
            for index in range(tree.node_count):
                if tree.children_left[index] == -1:
                    values = tree.value[index, 0]
                    nodes.append([float(values[1] / values.sum() if forest else values[0])])
                else:
                    nodes.append(
                        [
                            int(tree.feature[index]),
                            float(tree.threshold[index]),
                            int(tree.children_left[index]),
                            int(tree.children_right[index]),
                        ]
                    )
            trees.append(nodes)
        payload.update(kind="forest" if forest else "boost", trees=trees)
        if not forest:
            p = float(model.init_.class_prior_[1])
            payload.update(bias=math.log(p / (1 - p)), rate=float(model.learning_rate))
    return sio.dumps(
        {
            "numeric_model": json.dumps(
                payload, sort_keys=True, separators=(",", ":"), allow_nan=False
            )
        }
    )


def restore(blob, expected_hash):
    if len(blob) > 16 * 1024 * 1024 or hashlib.sha256(blob).hexdigest() != expected_hash:
        raise ValueError("Huella o tamaño de artefacto inválido")
    with ZipFile(BytesIO(blob)) as z:
        if sum(i.file_size for i in z.infolist()) > 32 * 1024 * 1024 or len(z.infolist()) > 16:
            raise ValueError("Contenido no permitido")
    if sio.get_untrusted_types(data=blob):
        raise ValueError("Tipos de confianza no autorizados")
    model = json.loads(sio.loads(blob, trusted=[])["numeric_model"])
    features = model["features"]
    if (
        model["version"] != 1
        or not 1 <= len(features) <= 256
        or len(set(features)) != len(features)
        or not all(isinstance(k, str) and k.isidentifier() for k in features)
        or not 0 <= model["threshold"] <= 1
    ):
        raise ValueError("Firma incompatible")
    xs, ys = map(np.asarray, model["calibration"])
    if not (
        xs.ndim == ys.ndim == 1
        and 0 < len(xs) == len(ys)
        and np.isfinite(xs).all()
        and np.isfinite(ys).all()
        and np.all(np.diff(xs) > 0)
        and np.all(np.diff(ys) >= 0)
        and min(ys) >= 0
        and max(ys) <= 1
    ):
        raise ValueError("Calibración inválida")
    if model["kind"] == "logit":
        if (
            len(model["weights"]) != len(features)
            or not np.isfinite([model["bias"], *model["weights"]]).all()
        ):
            raise ValueError("Coeficientes inválidos")
    elif model["kind"] in ("forest", "boost") and 1 <= len(model["trees"]) <= 512:
        for tree in model["trees"]:
            if not 1 <= len(tree) <= 8191:
                raise ValueError("Tamaño de árbol inválido")
            for i, node in enumerate(tree):
                if (
                    len(node) == 1
                    and math.isfinite(node[0])
                    and (model["kind"] != "forest" or 0 <= node[0] <= 1)
                ):
                    continue
                if (
                    len(node) != 4
                    or type(node[0]) is not int
                    or not 0 <= node[0] < len(features)
                    or not math.isfinite(node[1])
                    or not all(type(k) is int and i < k < len(tree) for k in node[2:])
                ):
                    raise ValueError("Nodo de árbol inválido")
    else:
        raise ValueError("Estimador incompatible")
    return model


def score(model, x):
    matrix = np.asarray(x, dtype=float)
    if (
        matrix.ndim != 2
        or matrix.shape[1] != len(model["features"])
        or not np.isfinite(matrix).all()
    ):
        raise ValueError("Vector de entrada incompatible")
    if model["kind"] == "logit":
        z = matrix @ np.asarray(model["weights"]) + model["bias"]
    else:
        matrix = matrix.astype(np.float32)
        z = np.zeros(len(matrix))
        for tree in model["trees"]:
            pending = [(0, np.arange(len(matrix)))]
            while pending:
                index, rows = pending.pop()
                node = tree[index]
                if len(node) == 1:
                    z[rows] += node[0]
                else:
                    left = matrix[rows, node[0]].astype(float) <= node[1]
                    pending.extend([(node[2], rows[left]), (node[3], rows[~left])])
        if model["kind"] == "forest":
            z /= len(model["trees"])
        else:
            z = z * model["rate"] + model["bias"]
    raw = z if model["kind"] == "forest" else 1 / (1 + np.exp(-np.clip(z, -700, 700)))
    if not np.isfinite(raw).all() or np.any((raw < 0) | (raw > 1)):
        raise ValueError("Probabilidad fuera de dominio")
    return raw, np.interp(raw, *model["calibration"])
