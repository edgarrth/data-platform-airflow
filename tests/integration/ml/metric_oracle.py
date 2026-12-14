"""AT-110. Comprobar los resultados del holdout sin usar las métricas de sklearn."""

import json
import math
import sys
from collections import Counter, defaultdict


def check(labels, scores, t, stats):
    def equal(expected, actual):
        if expected is None:
            if actual is not None:
                raise ValueError("Se esperaba un valor nulo")
        elif actual is None or not math.isclose(expected, actual, abs_tol=1e-10, rel_tol=1e-10):
            raise ValueError("Métrica divergente")

    n = len(labels)
    positive = sum(labels)
    negative = n - positive
    equal(n, stats["count"])
    equal(positive, stats["positive_count"])
    if (
        stats["state"] != "EVALUATED"
        or not min(positive, negative)
        or len(stats["calibration"]) != 10
    ):
        raise ValueError("Soporte insuficiente o curva incompleta")
    tn = tp = fn = fp = 0
    ranking = defaultdict(Counter)
    buckets = defaultdict(list)
    loss = brier = 0.0
    for y, p in zip(labels, scores, strict=True):
        ranking[p][y] += 1
        buckets[sum(p >= cut / 10 for cut in range(1, 10))].append((y, p))
        q = min(1 - 1e-10, max(1e-10, p))
        loss -= math.log(q if y else 1 - q)
        brier += (p - y) ** 2
        if p >= t:
            tp += y
            fp += 1 - y
        else:
            tn += 1 - y
            fn += y
    seen_pos = seen_neg = area = ks = ap = 0
    for p in sorted(ranking, reverse=True):
        a, b = ranking[p][1], ranking[p][0]
        area += b * (seen_pos + a / 2)
        seen_pos += a
        seen_neg += b
        ks = max(ks, seen_pos / positive - seen_neg / negative)
        ap += (a / positive) * seen_pos / (seen_pos + seen_neg)
    auc = area / (positive * negative)
    for metric, expected in dict(
        prevalence=positive / n,
        accuracy=(tp + tn) / n,
        tp=tp,
        fp=fp,
        tn=tn,
        fn=fn,
        auc=auc,
        ks=ks,
        gini=2 * auc - 1,
        ap=ap,
        f1=2 * tp / (2 * tp + fp + fn),
        recall=tp / positive,
        fpr=fp / negative,
        precision=tp / (tp + fp) if tp + fp else None,
        brier=brier / n,
        log_loss=loss / n,
        threshold=t,
        decision_rate=(tp + fp) / n,
    ).items():
        equal(expected, stats[metric])
    for i, bin_stats in enumerate(stats["calibration"]):
        bucket = buckets[i]
        equal(i / 10, bin_stats["lower"])
        equal((i + 1) / 10, bin_stats["upper"])
        equal(len(bucket), bin_stats["count"])
        for k, field in enumerate(["observed_rate", "mean_score"]):
            equal(sum(r[k] for r in bucket) / len(bucket) if bucket else None, bin_stats[field])


def verify_decision(rows, scores, baseline, coverage, manifest, metrics, decision):
    policy = manifest["policy"]
    threshold = manifest["threshold"]
    labels = rows.label.astype(int).tolist()
    check(labels, scores, threshold, metrics)

    def compare(expected, actual):
        if expected is None:
            if actual is not None:
                raise ValueError("Se esperaba valor nulo")
        elif actual is None or not math.isclose(expected, actual, abs_tol=1e-10, rel_tol=1e-10):
            raise ValueError("Discrepancia en evaluación por grupo o referencia")

    compare(coverage, metrics["coverage"])
    compare(baseline, manifest["baseline"])
    reference = sum((label - baseline) ** 2 for label in labels) / len(labels)
    compare(reference, metrics["baseline_brier"])
    groups = defaultdict(Counter)
    for group, label, score in zip(rows.audit_group, labels, scores, strict=True):
        groups[group][label, score >= threshold] += 1
    eligible = {}
    for group, counts in groups.items():
        tp, fn, fp, tn = (counts[k] for k in [(1, True), (1, False), (0, True), (0, False)])
        n = tp + fn + fp + tn
        if (
            n < max(policy["min_group"], policy["min_observations"])
            or min(tp + fn, fp + tn) < policy["min_class"]
        ):
            continue
        eligible[group] = tp / (tp + fn)
        for k, v in dict(
            tp=tp,
            fn=fn,
            fp=fp,
            tn=tn,
            accuracy=(tp + tn) / n,
            precision=tp / (tp + fp) if tp + fp else None,
            recall=eligible[group],
            fpr=fp / (fp + tn),
            f1=2 * tp / (2 * tp + fp + fn),
        ).items():
            compare(v, metrics["groups"][group][k])
    if eligible.keys() != metrics["groups"].keys():
        raise ValueError("Conjunto de grupos divergente")
    rates = list(eligible.values())
    gap = max(rates) - min(rates) if len(rates) > 1 else None
    compare(gap, metrics["tpr_gap"])
    latency = metrics["latency_ms_per_row"]
    if not math.isfinite(latency) or latency < 0:
        raise ValueError("Latencia inválida")
    latency_ok = latency <= policy["max_latency_ms_per_row"]
    if manifest["family"] == "fraud":
        quality = (
            metrics["ap"] >= sum(labels) / len(labels) + policy["ap_margin"]
            and metrics["recall"] >= policy["fraud_recall"]
            and metrics["fpr"] <= policy["max_fpr"]
        )
    else:
        quality = metrics["auc"] >= policy["min_auc"]
    expected = "NOT_EVALUABLE"
    if gap is not None:
        expected = (
            "APPROVED"
            if all(
                [quality, latency_ok, gap <= policy["max_tpr_gap"], metrics["brier"] <= reference]
            )
            else "REJECTED"
        )
    if decision != expected:
        raise ValueError("Decisión M05 divergente")


def main():
    sys.path.insert(0, "/opt/edep/ml-deps")
    from pe.axiz.pipelines.jobs.python.ml import training
    from pe.axiz.pipelines.jobs.spark.runtime import control

    policy = json.loads((training.ROOT / "config/model_policies.yaml").read_text())
    with control() as db:
        data = {}
        evidence = {}
        for key, metrics, decision, version in db.execute(
            """SELECT candidate_id,metrics,decision,policy_version FROM ml_control.validation ORDER BY candidate_id"""
        ).fetchall():
            model, manifest = training.load(db, key)
            if version != policy["version"] or manifest["policy"] != policy:
                raise ValueError("Política M05 no corresponde al paquete")
            family = manifest["family"]
            dataset = (family, manifest["dataset"])
            if dataset not in data:
                frame = training.frame(db, manifest["dataset"], family)

                def segment(name, frame=frame, manifest=manifest):
                    a, b = manifest["contract"][name + "_days"]
                    return frame[(frame.day >= a) & (frame.day < b)]

                test = segment("test")
                cohort = test.dropna(subset=["label"])
                data[dataset] = (
                    cohort,
                    len(cohort) / len(test),
                    float(segment("training").label.mean()),
                )
            rows, coverage, baseline = data[dataset]
            _, scores = training.score(model, rows[training.FEATURES].values)
            verify_decision(rows, scores.tolist(), baseline, coverage, manifest, metrics, decision)
            evidence[str(key)] = dict(
                family=family, count=len(rows), bins=len(metrics["calibration"])
            )
        print(json.dumps(evidence))


if __name__ == "__main__":
    main()
