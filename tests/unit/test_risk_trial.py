from uuid import uuid4

from scripts.risk_trial import CUTS, FAMILIES, reproducible


def test_reproducibility_requires_distinct_runs_same_approved_input():
    gold = str(uuid4())
    cuts = {code: str(uuid4()) for code in CUTS}
    trials = []
    for family in sorted(FAMILIES):
        for _ in range(2):
            trials.append(
                dict(
                    candidate=str(uuid4()),
                    validation=str(uuid4()),
                    family=family,
                    environment={"numpy": "2"},
                    policy="1",
                    threshold=0.2,
                    decision="REJECTED",
                    metrics={"state": "EVALUATED", "auc": 0.55},
                    training=220,
                    calibration=140,
                    dataset=cuts["M01"],
                    sha256="a" * 64,
                    artifact_sha256="a" * 64,
                )
            )
    data = dict(active=0, status="PASS", datasets=cuts, cuts=len(cuts), gold=gold, trials=trials)
    assert reproducible(data, gold)
    assert not reproducible(data | {"error": "ValueError"}, gold)
    assert not reproducible(data, str(uuid4()))
    assert not reproducible(data | {"active": 1}, gold)
    assert not reproducible(data | {"trials": trials[1:]}, gold)
    for patch in (
        {"validation": trials[1]["validation"]},
        {"candidate": trials[1]["candidate"]},
        {"artifact_sha256": "b" * 64},
        {"training": 0},
        {"decision": "APPROVED"},
        {"metrics": {"state": "EVALUATED", "auc": 0.65}},
        {"dataset": str(uuid4())},
    ):
        changed = [trials[0] | patch, *trials[1:]]
        assert not reproducible(data | {"trials": changed}, gold)
