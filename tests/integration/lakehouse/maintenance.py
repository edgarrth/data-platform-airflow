"""P24. Evitar mezclar ensayos, sustituir objetos o publicar recibos cambiados."""

from unittest.mock import MagicMock
from uuid import uuid4

import pytest
from pe.axiz.pipelines.jobs.python.processing.plans import digest
from pe.axiz.pipelines.jobs.spark.maintenance import verify
from pe.axiz.pipelines.jobs.spark.readers import versions


def case():
    run = uuid4()
    db = MagicMock()
    sources = []
    for process, table in (
        ("P21", "lake.lab.payments_" + uuid4().hex),
        ("P22", f"s3://format-lab/runs/{run.hex}/{uuid4().hex}/delta"),
    ):
        ref = {"payments": 1}
        result = dict(original=0, current=3, before="v1", after="v2", table=table)
        sources.append((process, ref, result, digest([ref, result])))
    db.execute.return_value.__iter__.return_value = sources
    return db, run, sources


@pytest.mark.parametrize("change", ["missing", "different", "outside", "tampered"])
def test_refuse_foreign_versions(change):
    db, run, rows = case()
    process, ref, item, sha = rows[-1]
    if change == "missing":
        rows.pop()
    else:
        if change == "different":
            ref["payments"] = 2
        if change == "outside":
            item["table"] = "s3://format-lab/runs/../payments"
        rows[-1] = (process, ref, item, sha if change == "tampered" else digest([ref, item]))
        if change == "tampered":
            item["original"] = 1
    with pytest.raises(ValueError):
        versions(db, run)


def test_verify_only_bound_reports():
    db, run, _ = case()
    report = dict(sha256="v2", protected=[0, 3])
    receipt = dict(report=report, hash=digest(report).hex())
    db.execute.return_value.fetchone.return_value = (receipt,)
    assert set(verify(db, run)) == {"P24_ICEBERG", "P24_DELTA"}
    report["protected"] = [0, 4]
    with pytest.raises(ValueError):
        verify(db, run)
    receipt["hash"] = digest(report).hex()
    with pytest.raises(ValueError):
        verify(db, run)
