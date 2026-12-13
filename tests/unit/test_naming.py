from uuid import uuid4

import pytest
from pe.axiz.pipelines.jobs.python.bronze_paths import (
    BATCH_ROOTS,
    HISTORY_ROOTS,
    check_manifest,
    check_stream_key,
    poll_prefix,
    stream_key,
)
from pe.axiz.pipelines.jobs.python.streaming.signals import ROUTES

from scripts.naming import relation


@pytest.mark.parametrize(
    "schema,name",
    [
        ("silver", "slv_payments"),
        ("silver", "tbl_cards"),
        ("ml_control", "tmp-123"),
        ("gold", "payments"),
        ("gold", "gold_payments"),
        ("gold_ml", "fct_scores"),
        ("silver", "X" * 65),
    ],
)
def test_reject_unapproved_names(schema, name):
    with pytest.raises(ValueError):
        relation(schema, name)


def test_bronze_domains():
    roots = [*BATCH_ROOTS.values(), *HISTORY_ROOTS.values()]
    assert len(roots) == len(set(roots))
    for prefix in roots:
        domain, name = prefix.split("/")
        assert domain in {"payments", "reference", "risk"}
        relation(domain, name)


@pytest.mark.parametrize("mode", ["full", "incremental", "snapshot"])
def test_document_route_and_legacy_reader(mode):
    cut = dict(dataset="disputes", mode=mode, batch_id=str(uuid4()), attempt_id=str(uuid4()))
    key = poll_prefix(cut) + uuid4().hex + "/manifest.json"
    assert key.startswith("risk/dispute_cases/route=" + mode + "/")
    for path in (key, key.replace("risk/dispute_cases/", "documents/")):
        check_manifest(cut, path)
        for field in ("batch_id", "attempt_id"):
            with pytest.raises(ValueError):
                check_manifest({**cut, field: str(uuid4())}, path)
        with pytest.raises(ValueError):
            check_manifest(cut, path.replace("/manifest", "/../manifest"))
        with pytest.raises(ValueError):
            check_manifest({**cut, "dataset": "authorizations"}, path)


@pytest.mark.parametrize("topic", sorted(ROUTES))
def test_stream_key_versions(topic):
    generation = uuid4()
    digest = bytes(range(32))
    key = stream_key(generation, topic, digest)
    assert key == f"stream/{topic}/generation={generation}/{digest.hex()}.jsonl"
    for path in (key, f"stream/{generation}/{topic}/{digest.hex()}.jsonl"):
        check_stream_key(path, generation, topic, digest)
        with pytest.raises(ValueError):
            check_stream_key(path, uuid4(), topic, digest)
        with pytest.raises(ValueError):
            check_stream_key(path, generation, topic, digest[::-1])
    with pytest.raises(ValueError):
        stream_key(generation, "../" + topic, digest)
