import time

import pytest

from scripts.recovery_report import check, checkpoint_origin


def restoration():
    key = "payment_correlation_live"
    path = f"s3://artifacts/savepoints/flink/{key}/1/savepoint-abc"
    checkpoint = f"s3://artifacts/checkpoints/flink/{key}/2/id/chk-11"
    row = dict(job_key=key, job_id="id", generation=2, savepoint_path=path)
    jobs = [dict(name=key + "-g2", state="RUNNING", jid="id")]
    status = dict(
        latest=dict(
            restored=dict(is_savepoint=True, external_path=path + "/"),
            completed=dict(
                id=11, external_path=checkpoint, trigger_timestamp=int(time.time() * 1000)
            ),
        )
    )
    return row, jobs, status


def test_restore_single_writer():
    row, jobs, status = restoration()
    jobs.append(dict(jobs[0], state="FINISHED", jid="prior"))
    report = check(row, jobs, status)
    assert report["checkpoint"].endswith("/2/id/chk-11")
    assert report["restored"].rstrip("/") == row["savepoint_path"]


@pytest.mark.parametrize(
    "issue",
    ["duplicate", "expired", "other_job", "wrong_origin", "wrong_generation", "not_savepoint"],
)
def test_restore_rejects_invalid_evidence(issue):
    row, jobs, status = restoration()
    current = status["latest"]["completed"]
    restored = status["latest"]["restored"]
    if issue == "duplicate":
        jobs.append(dict(jobs[0], jid="other"))
    if issue == "expired":
        current["trigger_timestamp"] -= 181000
    if issue == "other_job":
        jobs[0]["jid"] = "other"
    if issue == "wrong_origin":
        restored["external_path"] += "wrong"
    if issue == "wrong_generation":
        current["external_path"] = current["external_path"].replace("/2/", "/1/")
    if issue == "not_savepoint":
        restored["is_savepoint"] = False
    with pytest.raises(ValueError):
        check(row, jobs, status)


def after_outage():
    row, jobs, status = restoration()
    row.pop("savepoint_path")
    row.update(
        previous_id="old",
        previous_generation=1,
        approval_id="approved",
        start_run="start",
        model_release="PENDING_MODEL",
    )
    path = f"s3://artifacts/checkpoints/flink/{row['job_key']}/1/old/chk-10"
    status["latest"]["restored"].update(
        id=10, external_path=path, restore_timestamp=int(time.time() * 1000) - 32000
    )
    order = dict(
        action="START",
        state="RUNNING",
        run="start",
        job_key=row["job_key"],
        model_release="PENDING_MODEL",
        previous_id="old",
        generation=2,
        expected_generation=1,
        approval_id="approved",
        checkpoint=path,
    )
    return row, jobs, status, order


@pytest.mark.parametrize(
    "field",
    [
        "run",
        "action",
        "approval_id",
        "job_key",
        "generation",
        "previous_id",
        "expected_generation",
        "state",
        "model_release",
        "checkpoint",
    ],
)
def test_checkpoint_requires_exact_order(field):
    row, _, _, order = after_outage()
    order[field] = "other"
    with pytest.raises(ValueError):
        checkpoint_origin(row, order)


def test_checkpoint_requires_confirmed_generation_and_job():
    row, jobs, status, order = after_outage()
    row["checkpoint_origin"] = checkpoint_origin(row, order)
    assert check(row, jobs, status)["restored"] == order["checkpoint"]
    order["checkpoint"] = order["checkpoint"].replace("/1/old/", "/1/other/")
    with pytest.raises(ValueError):
        checkpoint_origin(row, order)


@pytest.mark.parametrize(
    "issue", ["earlier", "id", "missing_time", "no_progress", "other_origin", "duplicate"]
)
def test_reject_checkpoint_mismatch(issue):
    row, jobs, status, order = after_outage()
    row["checkpoint_origin"] = checkpoint_origin(row, order)
    saved = status["latest"]["restored"]
    current = status["latest"]["completed"]
    if issue == "earlier":
        saved["restore_timestamp"] = current["trigger_timestamp"] + 1
    if issue == "id":
        saved["id"] = 8
    if issue == "missing_time":
        del saved["restore_timestamp"]
    if issue == "other_origin":
        saved["external_path"] += "/other"
    if issue == "no_progress":
        current.update(id=10, external_path=current["external_path"].replace("chk-11", "chk-10"))
    if issue == "duplicate":
        jobs.append(dict(jobs[0], jid="residual"))
    with pytest.raises(ValueError):
        check(row, jobs, status)
