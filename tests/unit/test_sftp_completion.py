from unittest.mock import Mock

import pytest

from scripts.sftp_completion import committed


@pytest.mark.parametrize("kind", ["asset_triggered", "scheduled"])
@pytest.mark.parametrize(
    "dag", ["settlements_ingestion", "fees_sftp_ingestion", "adjustments_sftp_ingestion"]
)
def test_hybrid_requires_commit_and_asset_in_same_run(kind, dag):
    api = Mock()
    prefix = "publish." if dag == "settlements_ingestion" else ""
    row = dict(run_type=kind, state="success", dag_run_id="scheduled__2026-12-13T02:00:00+00:00")

    def page(task, state):
        return dict(total_entries=2, task_instances=[dict(task_id=prefix + task, state=state)])

    for state in ("skipped", "failed", "success"):
        api.request.side_effect = [page("commit_bronze", "success"), page("emit_asset", state)]
        assert committed(api, dag, row) == (state == "success")
        assert api.request.call_args.kwargs["params"]["offset"] == 1
    assert not committed(api, dag, row | {"run_type": "manual"})
    assert not committed(api, dag, row | {"state": "failed"})
