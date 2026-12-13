"""Políticas de tiempo de las extracciones y el día financiero."""

from datetime import UTC, date, datetime, timedelta

import pytest
from pe.axiz.data_engineering.application.window_resolver import WindowResolver


def test_financial_day_and_checkpoint_are_different():
    end = datetime(2026, 2, 2, 5, tzinfo=UTC)
    day = WindowResolver.financial_day(date(2026, 2, 1), as_of=end, inputs=("manifest",))
    assert day.end == end and day.start == end - timedelta(days=1)
    cursor = end - timedelta(hours=1)
    extraction = WindowResolver.extraction(
        batch_id="id", checkpoint=cursor, upper=end, source_id="seed"
    )
    assert extraction.business_date == day.business_date
    assert extraction.start == cursor - timedelta(minutes=15)
    assert extraction.start != day.start


def test_naive_or_non_advancing_cutoff_is_rejected():
    end = datetime(2026, 2, 2, 5, tzinfo=UTC)
    for cursor in (end, end + timedelta(seconds=1), end.replace(tzinfo=None)):
        with pytest.raises(ValueError):
            WindowResolver.extraction(batch_id="id", checkpoint=cursor, upper=end, source_id="seed")
