"""Controles P11. El oráculo sintético y los datos de conciliación son independientes."""

from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal, localcontext

import yaml

from .secure_csv import COLUMNS, Candidate


@dataclass(frozen=True)
class Reference:
    gross: Decimal
    fee: Decimal
    net: Decimal
    currency: str
    business_date: date | None = None


@dataclass(frozen=True)
class Link:
    transaction_id: str
    currency: str
    included: Decimal


@dataclass(frozen=True)
class Measure:
    errors: int
    evaluated: int
    total: int
    details: dict = field(default_factory=dict)


@dataclass(frozen=True)
class Result:
    rule: dict
    status: str
    cause: str | None
    measure: Measure | None


METRICS = {
    "mismatches": ("accuracy", "pre_commit"),
    "missing_cells": ("completeness", "pre_commit"),
    "missing_keys": ("completeness", "pre_commit"),
    "violations": ("consistency", "pre_commit"),
    "invalid_values": ("validity", "pre_commit"),
    "wrong_window": ("timeliness", "pre_commit"),
    "duplicate_excess": ("uniqueness", "pre_dedup"),
    "conflicting_ids": ("uniqueness", "post_dedup"),
}


def load_rules(path):
    catalog = yaml.safe_load(path.read_bytes())
    rules = catalog["rules"]
    if (
        catalog["contract"] != "2"
        or catalog["dataset"] != "settlements"
        or catalog["case"] != "CRY-SFTP-01"
        or not catalog["version"]
        or len(rules) != len(METRICS)
        or {r["metric"]: (r["dimension"], r["phase"]) for r in rules} != METRICS
        or len({(r["id"], r["phase"]) for r in rules}) != len(rules)
        or any(
            r.get("critical", True) is not (r["metric"] != "duplicate_excess") or r["max"] != 0
            for r in rules
        )
    ):
        raise ValueError("Plan de liquidaciones incompleto o contradictorio")
    return [
        {**r, "version": catalog["version"], "critical": r.get("critical", True)} for r in rules
    ]


def _measure(
    candidate: Candidate, oracle: dict[str, Reference], links: dict[str, list[Link]], window: date
):
    n = candidate.lines
    records = candidate.records
    cells = n * len(COLUMNS)
    present = cells - sum(candidate.missing)
    observed = {r.settlement_id for r in records if r.settlement_id}
    dates = [r.business_date for r in records if r.business_date]
    latest = max(dates, default=None)
    mismatches = compared = violations = evaluated = 0
    total_net = defaultdict(Decimal)
    expected_net = defaultdict(Decimal)
    absolute = defaultdict(Decimal)
    for row in records:
        values = row.gross_amount, row.fee, row.net_amount
        if None in values or row.currency is None or row.settlement_id is None:
            continue
        truth = oracle.get(row.settlement_id)
        if truth is not None:
            compared += 1
            mismatches += int(
                (*values, row.currency) != (truth.gross, truth.fee, truth.net, truth.currency)
            )
            total_net[row.currency] += row.net_amount
            expected_net[truth.currency] += truth.net
            if row.currency == truth.currency:
                absolute[row.currency] += abs(row.net_amount - truth.net)
        if row.transaction_id is None:
            continue
        matches = links.get(row.settlement_id, [])
        evaluated += 1
        violations += int(
            len(matches) != 1
            or matches[0].transaction_id != row.transaction_id
            or matches[0].currency != row.currency
            or row.net_amount != row.gross_amount - row.fee + matches[0].included
        )

    def amounts(values):
        return {key: format(value, ".2f") for key, value in values.items()}

    return {
        "mismatches": Measure(
            mismatches,
            compared,
            len(records),
            {
                "net_by_currency": amounts(total_net),
                "expected_net_by_currency": amounts(expected_net),
                "absolute_net_delta": amounts(absolute),
            },
        ),
        "missing_cells": Measure(
            sum(candidate.missing), cells, cells, dict(zip(COLUMNS, candidate.missing, strict=True))
        ),
        "missing_keys": Measure(
            len(oracle.keys() - observed),
            len(oracle),
            len(oracle),
            {"unexpected": len(observed - oracle.keys())},
        ),
        "violations": Measure(violations, evaluated, len(records)),
        "invalid_values": Measure(
            sum(candidate.invalid),
            present,
            cells,
            dict(zip(COLUMNS, candidate.invalid, strict=True)),
        ),
        "wrong_window": Measure(
            sum(
                row.business_date
                != (
                    oracle[row.settlement_id].business_date or window
                    if row.settlement_id in oracle
                    else window
                )
                for row in records
                if row.business_date is not None
            ),
            len(dates),
            len(records),
            {
                "required": window.isoformat(),
                "observed": latest.isoformat() if latest else None,
                "age_days": (window - latest).days if latest else None,
                "threshold_days": 0,
            },
        ),
        "duplicate_excess": Measure(n - len(records), n, n),
        "conflicting_ids": Measure(candidate.conflicts, len(observed), len(records)),
    }


def evaluate(rules, candidate, oracle, links, window):
    with localcontext() as context:
        context.prec = 38
        metrics = _measure(candidate, oracle, links, window)
    results = []
    for rule in rules:
        m = metrics[rule["metric"]]
        if m.errors > rule["max"]:
            status, cause = "FAIL", "THRESHOLD"
        elif not m.evaluated or m.evaluated < m.total:
            status, cause = "NOT_EVALUATED", "INSUFFICIENT_COVERAGE"
        else:
            status, cause = "PASS", None
        results.append(Result(rule, status, cause, m))
    return results


def delivery(admitted_at: datetime, deadline: datetime) -> bool:
    if admitted_at.utcoffset() is None or deadline.utcoffset() is None:
        raise ValueError("La puntualidad requiere zona horaria")
    return admitted_at <= deadline


def approved(results):
    return (
        len(results) == len(METRICS)
        and {r.rule["metric"] for r in results} == set(METRICS)
        and all(
            r.status == "PASS" or (not r.rule["critical"] and r.status == "FAIL") for r in results
        )
    )
