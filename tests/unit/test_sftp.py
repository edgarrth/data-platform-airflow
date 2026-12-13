"""Regresión del sondeo de P30 y de las tres sustituciones de FT-24."""

from datetime import UTC, datetime, timedelta
from io import BytesIO

import pytest
from pe.axiz.data_engineering.ingestion.sftp import (
    Attributes,
    Policy,
    Verification,
    fingerprint,
    observe,
    verify,
)

T0 = datetime(2026, 12, 12, tzinfo=UTC)
POLICY = Policy(60, 3, 120, 150)
FILE = Attributes(4, 100)


def seen(previous, seconds, attrs=FILE):
    return observe(previous, attrs, T0 + timedelta(seconds=seconds), POLICY)


def test_quiet_period_and_reset():
    first = seen(None, 0)
    assert seen(first, 59).count == 1
    second = seen(first, 60)
    assert not second.eligible(POLICY)
    third = seen(second, 120)
    assert third.eligible(POLICY)
    assert seen(third, 180, Attributes(5, 100)).count == 1
    assert seen(third, 180, Attributes(4, 101)).count == 1
    with pytest.raises(ValueError, match="orden"):
        seen(third, 110)


def test_empty_file_requires_contract():
    obs = None
    for t in (0, 60, 120):
        obs = seen(obs, t, Attributes(0, 100))
    assert not obs.eligible(POLICY)
    assert obs.eligible(POLICY, allow_empty=True)


def test_gap_preserves_progress_and_requires_an_extra_observation():
    second = seen(seen(None, 0), 60)
    gap = seen(second, 210)
    assert gap.count == 2 and gap.had_gap and not gap.eligible(POLICY)
    assert not seen(gap, 211).eligible(POLICY)
    stable = seen(gap, 900)
    assert stable.eligible(POLICY) and stable.had_gap
    assert not seen(stable, 1050).eligible(POLICY)


@pytest.mark.parametrize(
    ("first", "other", "previous", "outcome"),
    [
        (b"AAAA", b"BBBB", None, Verification.RETRY),
        (b"BBBB", b"BBBB", b"AAAA", Verification.REVISION_PENDING),
        (b"BBBB", b"BBBB", None, Verification.NO_BASELINE),
        (b"AAAA", b"AAAA", b"AAAA", Verification.DUPLICATE),
        (b"BBBB", None, b"AAAA", Verification.RETRY),
    ],
)
def test_double_read(first, other, previous, outcome):
    def digest(content):
        return None if content is None else fingerprint(BytesIO(content), 4, 10, 2)

    obs = seen(seen(seen(seen(None, 0), 60), 300), 600)
    assert obs.eligible(POLICY)
    assert (
        verify(obs, FILE, digest(first), reread=digest(other), committed=digest(previous))
        == outcome
    )
    assert (
        verify(obs, Attributes(4, 200), digest(first), reread=digest(first), committed=None)
        == Verification.RETRY
    )


@pytest.mark.parametrize(
    ("content", "size", "limit", "failure"),
    [
        (b"AB", 3, 3, EOFError),
        (b"ABC", 2, 3, ValueError),
        (b"AB", 2, 1, ValueError),
    ],
)
def test_incomplete_or_unbounded(content, size, limit, failure):
    with pytest.raises(failure):
        fingerprint(BytesIO(content), size, limit, 1)


def test_missing_configuration():
    with pytest.raises(ValueError):
        Policy.from_settings({})
