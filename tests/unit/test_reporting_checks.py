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
        (dict(privileged=True), {"AT-122"}),
        (dict(sequences=True), {"AT-122"}),
        (dict(datasource_identity=["postgres", "platform_control"]), {"AT-122"}),
        (dict(extra_columns=True), {"AT-122"}),
        (dict(extra_schemas=True), {"AT-122"}),
        (dict(definers=True), {"AT-122"}),
        (dict(column_denied=False), {"AT-122"}),
        (dict(secrets_checked=0), {"AT-122"}),
        (dict(secret_in_final_logs=True), {"AT-122"}),
        (dict(task_logs=0), {"AT-122"}),
        (dict(revoked_stale_grant=False), {"AT-122"}),
        (dict(new_view_denied=False), {"AT-122"}),
        (dict(non_views=True), {"AT-122"}),
        (dict(readable=["ops_reporting." + k for k in VIEWS | {"unreviewed"}]), {"AT-122"}),
        (dict(writes=True), {"AT-122"}),
        (dict(create_objects=True, alerts=1), {"AT-121", "AT-122"}),
    ],
)
def test_reporting_isolation(change, failed):
    record = dict(
        reader="grafana_reader",
        privileged=False,
        sequences=False,
        datasource_identity=["grafana_reader", "platform_control"],
        databases=["platform_control"],
        readable=["ops_reporting." + k for k in VIEWS],
        score_columns=0,
        memberships=0,
        session_settings=True,
        log_count=2,
        final_logs=2,
        task_logs=1,
        secrets_checked=1,
        extra_columns=False,
        extra_schemas=False,
        definers=False,
        column_denied=True,
        secret_in_final_logs=False,
        new_view_denied=True,
        revoked_stale_grant=True,
        writes=False,
        non_views=False,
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


def test_reject_candidate_with_existing_canary(tmp_path):
    from zipfile import ZipFile

    from scripts.candidate import review_archive

    candidate = tmp_path / "build.zip"
    canary = b"test-canary-" * 4
    with ZipFile(candidate, "w") as bundle:
        bundle.writestr("source.py", b"example=" + canary)
    with pytest.raises(ValueError, match="Credencial"):
        review_archive(candidate, [canary])
    assert review_archive(candidate, [b"different" * 7])["checked"] == 1


def test_datasource_identity_uses_the_live_query():
    from unittest.mock import Mock

    from scripts.provisioning import datasource_identity

    api = Mock()
    for values, expected in (
        ([["grafana_reader"], ["platform_control"]], ["grafana_reader", "platform_control"]),
        ([["postgres"], ["platform_control"]], None),
        ([["grafana_reader"], ["warehouse"]], None),
    ):
        api.post.return_value.raise_for_status.return_value.json.return_value = {
            "results": {"A": {"frames": [{"data": {"values": values}}]}}
        }
        assert datasource_identity(api) == expected
        query = api.post.call_args.kwargs["json"]["queries"][0]
        assert query["datasource"]["uid"] == "edep-postgres-ops"
        assert "current_user" in query["rawSql"] and "current_database()" in query["rawSql"]
