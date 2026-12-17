"""Mide rondas delimitadas por cierres reales y el uso compartido de Spark."""

from collections import defaultdict
from datetime import datetime
from itertools import pairwise

from pe.axiz.pipelines.jobs.python.streaming.signals import ROUTES

SILVER = {
    "reference_data_processing",
    "authorizations_silver",
    "payments_silver",
    "settlements_silver",
    "disputes_silver",
    "flink_operational_reconciliation",
}
CANONICAL = set(ROUTES) - {"payments.replay.v1", "authorizations.events.v1"}


def accounting(windows, start, end):
    timeline = {start, end}
    for row in windows:
        timeline.update(
            point for point in (row["closed"], row["consumed"]) if point and start <= point <= end
        )
    initial = arrived = processed = remaining = 0
    for row in windows:
        closed, consumed, count = row["closed"], row["consumed"], row["records"]
        initial += count if closed <= start and (not consumed or consumed > start) else 0
        arrived += count if start < closed <= end else 0
        processed += count if consumed and start < consumed <= end else 0
        remaining += count if closed <= end and (not consumed or consumed > end) else 0
    max_age = max(
        (
            (point - row["closed"]).total_seconds()
            for point in timeline
            for row in windows
            if row["closed"] <= point and (not row["consumed"] or row["consumed"] >= point)
        ),
        default=0,
    )
    return dict(
        initial=initial,
        arrived=arrived,
        processed=processed,
        remaining=remaining,
        entry_per_second=arrived / (end - start).total_seconds(),
        processed_per_second=processed / (end - start).total_seconds(),
        max_pending_age_seconds=max_age,
        reconciled=initial + arrived == processed + remaining,
    )


def summarize(windows, tasks, begin, finish):
    intervals = sorted(
        {
            row["closed"]
            for row in windows
            if row["dataset"] in CANONICAL and begin <= row["closed"] <= finish
        }
    )
    if len(intervals) < 2:
        return dict(status="INCOMPLETE", reason="Faltan cierres consecutivos", windows=windows)
    start, end = intervals[0], intervals[-1]
    users = defaultdict(float)
    edges = []
    for task in tasks:
        if task["pool"] != "heavy_compute" or not task["queued_when"]:
            continue
        left = max(start, datetime.fromisoformat(task["queued_when"]))
        right = min(end, datetime.fromisoformat(task["end_date"]) if task["end_date"] else end)
        if left >= right:
            continue
        edges.append((left, right))
        dag = task["dag_id"]
        kind = "silver" if dag in SILVER else "ml" if dag.startswith("ml_") else "other"
        if dag.startswith("financial_gold_") or dag == "gold_iceberg_publication":
            kind = "gold"
        users[kind] += (right - left).total_seconds()
    edges.sort()
    complete = not any(previous[1] > following[0] for previous, following in pairwise(edges))
    span = (end - start).total_seconds()
    coverage = {
        topic: accounting([row for row in windows if row["dataset"] == topic], start, end)
        for topic in sorted({row["dataset"] for row in windows} & CANONICAL)
    }
    occurrence = sum(users.values()) / span
    return dict(
        status="MEASURED" if complete else "INCOMPLETE",
        boundaries=[value.isoformat() for value in intervals],
        busy_seconds=dict(users),
        heavy_occupancy=occurrence if complete else None,
        within_budget=complete and occurrence < 0.70,
        datasets=coverage,
        windows=windows,
    )
