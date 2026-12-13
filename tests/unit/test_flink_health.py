from copy import deepcopy

import pytest
from pe.axiz.pipelines.jobs.python.streaming.flink_health import BASE, probe


@pytest.mark.parametrize(
    "issue",
    [
        "none",
        "orphan",
        "wrong_generation",
        "stale",
        "missing",
        "wrong_id",
        "stopped",
        "duplicate",
        "wrong_path",
    ],
)
def test_checkpoint_and_generation(issue):
    expected = [
        (name, 1, str(i) * 32, "RUNNING", "PENDING_MODEL")
        for i, name in enumerate(["fraud_risk_live", "payment_correlation_live"])
    ]
    jobs = [dict(name=f"{key}-g1", jid=job, state="RUNNING") for key, _, job, _, _ in expected]
    jobs.append(dict(name="fraud_risk_live-g0", jid="2" * 32, state="FAILED"))

    def get(url):
        if url == BASE + "/overview":
            return {"slots-total": 4, "taskmanagers": 1, "slots-available": 2, "jobs-failed": 1}
        if url == BASE + "/jobs/overview":
            return dict(jobs=jobs)
        key = url.split("/")[-2]
        path = f"s3://artifacts/checkpoints/flink/{key}/chk-19"
        latest = dict(id=19, trigger_timestamp=10000, external_path=path)
        if issue == "stale":
            latest["trigger_timestamp"] = 0
        if issue == "missing":
            latest = None
        if issue == "wrong_path":
            latest["external_path"] = "s3://other/"
        return dict(latest=dict(completed=latest), counts=dict(failed=1))

    if issue == "orphan":
        jobs.pop(0)
    if issue == "wrong_generation":
        jobs[0]["name"] = "fraud_risk_live-g2"
    if issue == "wrong_id":
        jobs[0]["jid"] = "9" * 32
    if issue == "stopped":
        jobs[0]["state"] = "RESTARTING"
    if issue == "duplicate":
        jobs.append(deepcopy(jobs[0]))
    healthy, details = probe(expected, get, lambda: 185)
    assert healthy == (issue == "none")
    assert len(details["jobs"]) == 2


@pytest.mark.parametrize(
    "generation,section,valid",
    [
        (1, "", True),
        (2, "", False),
        (2, "key/1/", False),
        (2, "key/2/", True),
        (2, "other/2/", False),
    ],
)
def test_checkpoint_path(generation, section, valid):
    from pe.axiz.pipelines.jobs.python.streaming.flink_health import checkpoint

    job_id = "b" * 32
    path = f"s3://artifacts/checkpoints/flink/{section}{job_id}/chk-106"
    row = dict(external_path=path, trigger_timestamp=10000, id=106)
    assert bool(checkpoint("key", generation, job_id, row, 100)) == valid
    assert not checkpoint("key", generation, job_id, {**row, "id": 105}, 100)
