from unittest.mock import Mock

import pytest
from pe.axiz.pipelines.jobs.python.governance.access import check_reader


def test_read_only_metadata_requires_explicit_denial():
    api = Mock()
    decisions = {"ViewBasic": "allow", "Delete": "deny", "EditDescription": "deny"}
    for change in (
        {},
        {"Delete": "conditionalAllow"},
        {"EditDescription": "allow"},
        {"ViewBasic": "deny"},
    ):
        api.get.return_value = {
            "permissions": [
                dict(operation=key, access=value) for key, value in (decisions | change).items()
            ]
        }
        if change:
            with pytest.raises(PermissionError):
                check_reader(api, {"id": "entity"})
        else:
            assert check_reader(api, {"id": "entity"}) == decisions
        api.get.assert_called_with("permissions/table/entity")
