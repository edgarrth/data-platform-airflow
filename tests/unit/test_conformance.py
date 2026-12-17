from datetime import UTC, datetime
from decimal import Decimal
from itertools import pairwise

import pytest
from pe.axiz.pipelines.jobs.python.processing import conformance as rules


@pytest.mark.parametrize(
    "value", [True, 1.125, "NaN", "1e3", "0", "-1", "3.567", "10000000000000000", None]
)
def test_money_never_rounds_or_coerces_floats(value):
    with pytest.raises(rules.Rejection, match="INVALID_AMOUNT"):
        rules.money(value, {})


def test_signed_adjustments_are_exact():
    assert rules.signed_money({"amount": -1.2}) == Decimal("-1.20")
    assert rules.signed_money({"amount": "+1.01"}) == Decimal("1.01")
    for bad in ("--2.10", "-+0.1", "-1.001", "-0.00"):
        with pytest.raises(rules.Rejection):
            rules.signed_money({"amount": bad})


def test_source_formats():
    assert rules.money("AeI=", {}, binary=True) == Decimal("4.82")
    assert rules.money("0234", {}) == Decimal("0234")
    with pytest.raises(rules.Rejection):
        rules.money("0234", {}, binary=True)
    assert rules.currency({"currency": " do\u0301lares "}) == "USD"
    assert rules.utc("2026-01-01T00:00:00-05:00", {}) == datetime(2026, 1, 1, 5, tzinfo=UTC)
    with pytest.raises(rules.Rejection):
        rules.utc("2026-01-01", {})
    with pytest.raises(rules.Rejection):
        rules.calendar_day({"business_date": "2026-02-30"})
    for value in ("NaN", "0", "1.000000001", "-5"):
        with pytest.raises(rules.Rejection):
            rules.fx_rate(dict(target_currency="PEN", rate=value))


def customer(version, day, **changes):
    return {
        **dict(
            customer_id="C",
            segment="Retail",
            country="pe",
            source_version=version,
            monthly_income="123.30",
            updated_at="2026-03-01T00:00:00Z",
            effective_at=f"2026-02-{day:02}T00:00:00-05:00",
        ),
        **changes,
    }


def test_temporal_revision_tombstone_and_replay():
    first = customer(1, 1)
    second = customer(2, 3, segment="premium")
    late = customer(3, 2, segment="business")
    end = customer(4, 4, deleted=True)
    records = [second, late, end, first, {**first, "_offset": 11}]
    history = rules.history("customers", records)
    assert history == rules.history("customers", reversed(records))
    assert [item["source_version"] for item in history] == [1, 3, 2, 4]
    assert not any(item["is_current"] for item in history)
    assert all(a["valid_to"] == b["valid_from"] for a, b in pairwise(history))
    assert rules.latest(records, "customer_id") == []
    assert len(rules.history("customers", [first, customer(2, 2)])) == 1
    with pytest.raises(rules.Rejection, match="EFFECTIVE_TIME_CONFLICT"):
        rules.history("customers", [first, customer(2, 1)])


def test_preceding_conflict_has_no_sensitive_values():
    row = customer(1, 1, monthly_income="91234.56", _offset=87, _window="w")
    with pytest.raises(rules.Rejection, match="VERSION_CONFLICT") as exc:
        rules.latest([customer(2, 2), customer(1, 1), row], "customer_id")
    assert exc.value.ref == {"_window": "w", "_offset": 87}
    assert "91234" not in str(exc.value)
    assert len(exc.value.digest) == 32


def test_no_implicit_cross_source_correspondence():
    history = rules.history("customers", [customer(1, 1), customer(1, 2, customer_id="D")])
    profile = dict(business_id="rest-1", customer_ref="C")
    assert len(rules.key_map(history, [], [profile], [])) == 3
    for target in ("D", "missing"):
        with pytest.raises(rules.Rejection):
            rules.key_map(history, [], [profile, dict(profile, customer_ref=target)], [])
