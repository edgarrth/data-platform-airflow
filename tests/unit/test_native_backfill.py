from scripts.native_backfill import contiguous_intervals


def test_backfill_keeps_only_the_intervals_with_approved_inputs():
    rows = [
        {"start": "2026-12-17T00:50:00+00:00", "end": "2026-12-17T00:52:00+00:00"},
        {"start": "2026-12-17T00:54:00+00:00", "end": "2026-12-17T00:56:00+00:00"},
        {"start": "2026-12-16T19:56:00-05:00", "end": "2026-12-16T19:58:00-05:00"},
    ]
    assert contiguous_intervals(rows) == [rows[:1], rows[1:]]
