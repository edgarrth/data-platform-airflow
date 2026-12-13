"""Casos locales de la sonda G0. El solapamiento real requiere el worker Celery."""

from io import BytesIO

import pytest
from pe.axiz.data_engineering.airflow.sftp_probe import (
    BLOCK,
    BLOCKS,
    SIZE,
    check_host_policy,
    overlap_ns,
    timed_read,
)


def test_transfer_verification():
    data = BLOCK * BLOCKS
    assert timed_read(BytesIO(data))["bytes_read"] == SIZE
    with pytest.raises(ValueError, match="Contenido"):
        timed_read(BytesIO(b"!" + data[1:]))


def test_overlap_requires_concurrent_reads():
    first = {"start_ns": 1, "end_ns": 10, "bytes_read": SIZE}
    second = {"start_ns": 3, "end_ns": 11, "bytes_read": SIZE}
    assert overlap_ns(first, second) == 7
    with pytest.raises(ValueError, match="solapamiento"):
        overlap_ns(first, {**second, "start_ns": 10})


def test_pinned_host_key():
    config = {"host_key": "test", "no_host_key_check": "false"}
    check_host_policy(config)
    for invalid in (
        {},
        {"host_key": ""},
        {"no_host_key_check": True},
        {"allow_host_key_change": "true"},
    ):
        with pytest.raises(ValueError):
            check_host_policy({**config, **invalid} if invalid else {})
