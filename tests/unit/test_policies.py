import json
from pathlib import Path

import pytest
from jsonschema import ValidationError
from pe.axiz.pipelines.jobs.python.ml.policies import load_policy, validate_policy

CONFIG = Path("ml/config")


@pytest.mark.parametrize(
    "entry",
    [
        {"min_class": 0},
        {"min_class": 9999},
        {"min_auc": 1.01},
        {"smoothing": float("nan")},
        {"psi_warning": 2},
        {"candidate_thresholds": [0.2, 0.1]},
        {"candidate_thresholds": [0.1, 0.1]},
        {"version": "1.0"},
        {"min_observations": True},
        {"auto_approve": True},
    ],
)
def test_reject_policy(entry):
    policy = load_policy(CONFIG)
    schema = json.loads((CONFIG / "model_policies.schema.json").read_text())
    with pytest.raises((ValueError, ValidationError)):
        validate_policy(policy | entry, schema)
