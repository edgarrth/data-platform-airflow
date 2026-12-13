"""Avisos de control excluyentes de P31."""

import json
from unittest.mock import Mock
from uuid import uuid4

import pytest
from pe.axiz.pipelines.jobs.python.streaming.signals import accept, asset


@pytest.mark.parametrize(
    "dataset,event,expected",
    [
        ("payments.events.v1", "bronze_payments_committed", "bronze.payments.ready"),
        (
            "cdc.mongo.source_disputes.disputes",
            "bronze_cdc_committed",
            "bronze.cdc.disputes.raw_committed",
        ),
        ("risk.alerts.v1", "bronze_risk_committed", "bronze.risk_alerts.ready"),
    ],
)
def test_signal(dataset, event, expected):
    m = Mock()
    m.topic.return_value = "data.pipeline.events.v1"
    ids = dict(window_id=str(uuid4()), generation=str(uuid4()), dataset=dataset)
    body = dict(**ids, type=event, schema_version=1)
    m.value.return_value = json.dumps(body).encode()
    assert accept(m) == ids and asset(dataset) == expected
    for invalid in (
        None,
        b"{",
        b"[]",
        b"a" * 2049,
        json.dumps({**body, "type": "unknown"}).encode(),
        json.dumps({**body, "generation": None}).encode(),
    ):
        m.value.return_value = invalid
        assert accept(m) is None
    m.topic.return_value = "data.lineage.events.v1"
    m.value.return_value = json.dumps(body).encode()
    assert accept(m) is None


def test_utf8_boundaries():
    from pe.axiz.pipelines.jobs.python.streaming.signals import fragments

    assert list(fragments(["á", "bbb", "cc", "ab"], 7)) == [["á", "bbb"], ["cc", "ab"]]
    with pytest.raises(ValueError):
        list(fragments(["abá"], 4))


def test_bounded_malformed_event():
    message = Mock()
    message.topic.return_value = "data.pipeline.events.v1"
    message.value.return_value = b"[" * 1024 + b"]" * 1024
    assert accept(message) is None
