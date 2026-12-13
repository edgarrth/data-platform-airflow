from uuid import uuid4

import pytest
from pe.axiz.pipelines.jobs.python.bronze_paths import HISTORY_ROOTS, poll_prefix, stream_key

from scripts.bronze_inventory import layout


@pytest.mark.parametrize("dataset", ["P06", "P07"])
def test_history_bound_to_source_and_digest(dataset):
    digest = bytes(range(32)).hex()
    row = dict(kind="history", dataset=dataset, digest=digest)
    suffix = f"/{digest}/raw.json.gz"
    key = HISTORY_ROOTS[dataset] + suffix
    assert layout(dict(row, key=key)) == "current"
    assert layout(dict(row, key="reference/risk/" + dataset + suffix)) == "legacy"
    for bad in (key.replace(digest, "a" * 64), key + "/other", "risk/dispute_cases" + suffix):
        with pytest.raises(ValueError):
            layout(dict(row, key=bad))


def test_mongo_manifest_bound_to_registered_batch():
    batch = str(uuid4())
    cut = dict(dataset="disputes", mode="snapshot", batch_id=batch, attempt_id=str(uuid4()))
    key = "s3://bronze/" + poll_prefix(cut) + uuid4().hex + "/manifest.json"
    row = dict(
        kind="batch",
        dataset="disputes",
        batch=batch,
        key=key,
        attempt=cut["attempt_id"],
        mode=cut["mode"],
    )
    assert layout(row) == "current"
    assert layout(dict(row, key=key.replace("risk/dispute_cases/", "documents/"))) == "legacy"
    with pytest.raises(ValueError):
        layout(dict(row, batch=str(uuid4())))


def test_sftp_bound_to_dataset():
    batch = str(uuid4())
    attempt = str(uuid4())
    key = f"s3://bronze/payments/fees/business_date=2025-01-01/batch_id={batch}/attempt_id={attempt}/{uuid4().hex}/manifest.json"
    row = dict(kind="batch", dataset="fees", batch=batch, key=key, attempt=attempt)
    assert layout(row) == "current"
    with pytest.raises(ValueError):
        layout(dict(row, attempt=str(uuid4())))
    for invalid in (
        key.replace("2025-01-01", "2025-02-30"),
        key.replace("fees", "settlements"),
        key.replace("fees", "fees/.."),
        key.replace("s3://bronze/", "s3://bronze/bronze/"),
    ):
        with pytest.raises(ValueError):
            layout(dict(row, key=invalid))


def test_cdc_bound_to_topic():
    dataset = "cdc.mongo.source_disputes.investigations"
    generation = str(uuid4())
    digest = bytes(range(32))
    row = dict(kind="stream", dataset=dataset, generation=generation, digest=digest.hex())
    key = stream_key(generation, dataset, digest)
    assert layout(dict(row, key=key)) == "current"
    assert layout(dict(row, key=f"stream/{generation}/{dataset}/{digest.hex()}.jsonl")) == "legacy"
    with pytest.raises(ValueError):
        layout(dict(row, key=key, dataset="cdc.mongo.source_disputes.disputes"))
