import re
from pathlib import Path

import pytest

from scripts.host_env import EXPLICIT, IMPORTS, requirements
from scripts.interfaces import header, request_body


def test_host_locks():
    records = EXPLICIT.read_text().splitlines()
    assert records[0] == "@EXPLICIT" and len(records) > 1
    for url in records[1:]:
        assert re.fullmatch(
            r"https://conda\.anaconda\.org/conda-forge/(linux-64|noarch)/[^/]+#[0-9a-f]{64}", url
        )
    for name in IMPORTS:
        files = requirements(name)[1::2]
        assert files and all(Path(f).is_file() for f in files)


@pytest.mark.parametrize("value", ["", "fake\r\nX-Header: value", "Bearer fake", "fake\n"])
def test_header_rejects_invalid_values(tmp_path, value):
    with pytest.raises(ValueError):
        header(tmp_path, "observer", value)
    assert not list(tmp_path.iterdir())


def test_request_files(tmp_path):
    auth = header(tmp_path, "observer", "fake.jwt.value")
    assert auth.stat().st_mode & 0o777 == 0o600
    assert auth.read_text() == "Authorization: Bearer fake.jwt.value\n"
    with pytest.raises(FileExistsError):
        header(tmp_path, "observer", "fake")
    first, second = (request_body("f" * 64, "2025-01-01") for _ in range(2))
    assert first["dag_run_id"] != second["dag_run_id"]
    assert first["conf"] == second["conf"] == dict(seed_id="f" * 64, business_date="2025-01-01")
