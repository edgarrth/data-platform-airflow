import pytest

from scripts.reporting_checks import VIEWS, evaluate


@pytest.mark.parametrize(
    "change,failed",
    [
        ({}, set()),
        (dict(candidates=1), {"AT-121"}),
        (dict(unique_prediction_index=False), {"AT-121"}),
        (dict(readable=["ml_control.prediction"]), {"AT-122"}),
        (dict(databases=["platform_control", "warehouse"]), {"AT-122"}),
        (dict(individual_scores=None), {"AT-122"}),
        (dict(secret_in_zip=True), {"AT-122"}),
        (dict(secret_in_startup_logs=True), {"AT-122"}),
        (dict(writes=True), {"AT-122"}),
        (dict(create_objects=True, alerts=1), {"AT-121", "AT-122"}),
    ],
)
def test_reporting_isolation(change, failed):
    record = dict(
        reader="grafana_reader",
        databases=["platform_control"],
        readable=["ops_reporting." + k for k in VIEWS],
        score_columns=0,
        memberships=0,
        session_settings=True,
        writes=False,
        create_schema=False,
        create_objects=False,
        individual_scores=False,
        secret_in_zip=False,
        secret_in_startup_logs=False,
        unique_prediction_index=True,
        candidates=0,
        evaluations=0,
        batches=0,
        alerts=0,
    )
    assert {case for case, passed in evaluate(record | change).items() if not passed} == failed
