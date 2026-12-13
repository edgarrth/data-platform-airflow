"""D-70. No inferir la clasificación de los ajustes a partir del saldo."""

from dataclasses import replace
from datetime import date, timedelta
from decimal import Decimal

import pytest
from pe.axiz.pipelines.jobs.python.processing.adjustments import Adjustment, reconcile

DAY = date(2026, 1, 1)
POST = Adjustment(
    "a",
    1,
    "s1",
    "t1",
    "m1",
    "PEN",
    Decimal("-10.00"),
    DAY,
    DAY + timedelta(days=3),
    "POST_SETTLEMENT",
)


def calculate(*events, **options):
    return reconcile(
        settlement_id="s1",
        transaction_id="t1",
        merchant_id="m1",
        currency="PEN",
        business_date=DAY,
        csv_admitted=DAY,
        base=Decimal("100.00"),
        adjustments=list(events),
        oracle=options.pop(
            "oracle", {(a.adjustment_id, a.source_version, "s1"): "POST_SETTLEMENT" for a in events}
        ),
        **options,
    )


def test_posted_once_then_included_in_joint_revision():
    assert calculate().net_current == 100
    current = calculate(POST, POST)
    assert (current.net_expected, current.net_current, current.classification_errors) == (
        100,
        90,
        (),
    )
    change = replace(POST, inclusion="INCLUDED", source_version=2)
    with pytest.raises(ValueError, match="conjunta"):
        calculate(change, prior={"a": POST})
    updated = calculate(POST, change, corrected_csv=True, oracle={("a", 2, "s1"): "INCLUDED"})
    assert (updated.net_expected, updated.net_current, updated.post) == (90, 90, 0)


def test_offsetting_errors():
    first = replace(POST, inclusion="INCLUDED")
    second = replace(first, adjustment_id="b", amount=Decimal("10.00"))
    assert calculate(first).net_expected == 90
    result = calculate(first, second)
    assert (result.net_expected, result.net_current, result.included, result.post) == (
        100,
        100,
        0,
        0,
    )
    assert result.classification_errors == ("a", "b")


def test_age_bound_and_authorization():
    last = replace(POST, first_admitted=DAY + timedelta(days=31))
    pending = replace(last, first_admitted=DAY + timedelta(days=32))
    assert calculate(last).net_current == 90
    result = calculate(pending)
    assert (result.net_current, result.pending) == (100, ("a",))
    assert calculate(replace(pending, authorization=("actor", " "))).pending == ("a",)
    assert (
        calculate(
            replace(pending, authorization=("actor", "disputa resuelta")), prior={"a": pending}
        ).net_current
        == 90
    )
    with pytest.raises(ValueError):
        calculate(last, prior={"a": pending})
    with pytest.raises(ValueError):
        calculate(replace(pending, source_version=2, inclusion="INCLUDED"), prior={"a": pending})


@pytest.mark.parametrize(
    "change",
    [
        {"amount": Decimal("1.009")},
        {"merchant_id": "m2"},
        {"transaction_id": "t2"},
        {"currency": "USD"},
        {"settlement_id": "s2"},
        {"effective": DAY - timedelta(days=1)},
        {"inclusion": "INCLUDED", "effective": DAY + timedelta(days=1)},
    ],
)
def test_reject_invalid_targets(change):
    with pytest.raises(ValueError):
        calculate(replace(POST, **change))


def test_latest_pending_version_does_not_reapply_old_amount():
    revision = replace(POST, source_version=2, first_admitted=DAY + timedelta(days=32))
    assert calculate(revision, POST).net_current == 100
    with pytest.raises(ValueError):
        calculate(POST, replace(POST, amount=Decimal("1")))
