import json
from unittest.mock import Mock

import pytest

from scripts.semantic_failure import check


def test_revocation_forbidden_outside_lab():
    invoke = Mock()
    with pytest.raises(ValueError):
        check("edep", ["-p", "edep"], invoke, "python", "compose", {})
    invoke.assert_not_called()


@pytest.mark.parametrize("fault", [None, "role", "release", "catalog", "restoration", "state"])
def test_consumer_recovers_same_catalog_and_release(fault):
    lab = "edep-test-" + "a" * 16
    context = {"semantic": "sem", "views": {"payment_activity": {"rows": 21, "contract": "before"}}}
    before = dict(release="sem", digest="abc", rows=21)
    after = dict(before)
    denial = dict(role="semantic_reader", denied="42501")
    observed = json.loads(json.dumps(context))
    if fault == "role":
        denial["role"] = "postgres"
    elif fault == "release":
        before["release"] = "outdated"
    elif fault == "catalog":
        observed["views"]["payment_activity"]["contract"] = "other"
    elif fault == "restoration":
        after["digest"] = "def"
    elif fault == "state":
        denial["denied"] = "42P01"
    invoke = Mock(
        side_effect=["\n".join(map(json.dumps, [before, denial, after])), json.dumps(observed)]
    )
    args = lab, ["-p", lab], invoke, "python", "host", context
    if fault:
        with pytest.raises(ValueError):
            check(*args)
    else:
        assert check(*args)["after"] == before
