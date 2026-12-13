"""Identidad y selección temporal sobre la versión que produjo cada predicción."""

from datetime import UTC, datetime, time, timedelta
from zoneinfo import ZoneInfo

from ..processing.plans import digest


def decision(day):
    return datetime.combine(day, time(3), tzinfo=ZoneInfo("America/Lima")).astimezone(UTC)


def identity(name, key, contract, family, entity, instant):
    if instant.tzinfo is None:
        raise ValueError("Decisión sin zona horaria")
    return digest(
        [
            "v1",
            "baseline",
            "BATCH",
            family,
            entity,
            instant.astimezone(UTC).isoformat(),
            name,
            str(key),
            contract,
        ]
    ).hex()


def weekly(data, scores, cutoff, horizon):
    # El último domingo cerrado excluye la semana con horizonte aún abierto.
    last = cutoff - timedelta(days=horizon)
    end = last - timedelta(days=(last.weekday() + 1) % 7)
    start = end - timedelta(days=6)
    eligible = data[data.t0.between(start, end) & data.source_id.isin(scores)]
    labelled = eligible[eligible.label.notna() & (eligible.label_available_at <= cutoff)]
    return labelled, dict(
        week_start=str(start),
        week_end=str(end),
        eligible=len(eligible),
        pending=len(eligible) - len(labelled),
        coverage=len(labelled) / max(1, len(eligible)),
    )


def performance(metrics, reference, family, policy):
    if metrics["state"] != "EVALUATED":
        return metrics["state"]
    if family == "fraud":
        failed = (
            metrics["ap"] < metrics["prevalence"] + policy["ap_margin"]
            or metrics["recall"] < policy["fraud_recall"]
            or metrics["fpr"] > policy["max_fpr"]
        )
    else:
        failed = metrics["auc"] < policy["min_auc"]
    if failed or metrics["brier"] > metrics["baseline_brier"]:
        return "CRITICAL"
    if reference["auc"] - metrics["auc"] >= policy["auc_drop_warning"]:
        return "DEGRADED"
    return "HEALTHY"
