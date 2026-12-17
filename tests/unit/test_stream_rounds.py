from datetime import UTC, datetime, timedelta

from scripts.stream_rounds import summarize


def test_round_accounting_carries_pending_rows_across_real_closures():
    origin = datetime(2026, 12, 17, 1, tzinfo=UTC)
    topic = "payments.events.v1"

    def at(seconds):
        return origin + timedelta(seconds=seconds)

    windows = [
        {"dataset": topic, "closed": at(0), "consumed": at(70), "records": 5},
        {"dataset": topic, "closed": at(120), "consumed": at(130), "records": 20},
        {"dataset": topic, "closed": at(180), "consumed": None, "records": 40},
    ]
    tasks = [
        {
            "dag_id": dag,
            "pool": "heavy_compute",
            "queued_when": at(begin).isoformat(),
            "end_date": at(end).isoformat(),
        }
        for dag, begin, end in (
            ("payments_silver", -10, 30),
            ("financial_gold_build", 30, 75),
            ("ml_feature_build", 130, 200),
        )
    ]
    evidence = summarize(windows, tasks, at(0), at(200))
    assert evidence["busy_seconds"] == {"silver": 30, "gold": 45, "ml": 50}
    assert evidence["within_budget"]
    totals = evidence["datasets"][topic]
    assert [totals[key] for key in ("initial", "arrived", "processed", "remaining")] == [
        5,
        60,
        25,
        40,
    ]
    assert totals["reconciled"]
    assert totals["max_pending_age_seconds"] == 70
    duplicate_usage = summarize(windows, [*tasks, tasks[0]], at(0), at(200))
    assert duplicate_usage["status"] == "INCOMPLETE"
    assert duplicate_usage["heavy_occupancy"] is None
