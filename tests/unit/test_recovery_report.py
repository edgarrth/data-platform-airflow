import time

import pytest

from scripts.recovery_report import check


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
