"""Fallo de red en microbatch, confirmación y rechazos en el límite de certificación."""

from unittest.mock import Mock

import psycopg
import pytest
from pe.axiz.pipelines.jobs.python.governance import attestation, gate, results
from pe.axiz.pipelines.jobs.python.processing.plans import digest
from pe.axiz.pipelines.jobs.spark.microbatch import normalize, oracle

from infrastructure.init import runtime


def test_transient_connection_reopens_same_work(monkeypatch):
    from contextlib import nullcontext

    db = object()
    connect = Mock(
        side_effect=[psycopg.errors.ConnectionTimeout(), nullcontext(db), nullcontext(db)]
    )
    delay = Mock()
    monkeypatch.setattr(runtime, "pg", connect)
    monkeypatch.setattr("time.sleep", delay)
    operation = Mock(side_effect=[psycopg.errors.SerializationFailure(), "ok"])
    assert runtime.stream_transaction(operation) == "ok"
    assert [call.args for call in delay.call_args_list] == [(1,), (2,)]
    assert all(call.args == (db,) for call in operation.call_args_list)
    assert connect.call_count == 3


def test_bounded_retries_and_fail_closed(monkeypatch):
    monkeypatch.setattr("time.sleep", Mock())
    for failure, n in [
        (psycopg.errors.ConnectionTimeout(), 4),
        (psycopg.OperationalError("password authentication failed"), 1),
    ]:
        connect = Mock(side_effect=failure)
        monkeypatch.setattr(runtime, "pg", connect)
        with pytest.raises(psycopg.OperationalError):
            runtime.stream_transaction(Mock())
        assert connect.call_count == n
    producer = Mock()
    producer.flush.side_effect = [1, 1, 0, 2, 1, 1]
    assert runtime.flush_pending(producer) and not runtime.flush_pending(producer)
    producer.produce.assert_not_called()


def test_event_collision():
    row = normalize(
        dict(event_id="id", event_time="2026-02-01T00:00:00Z", currency="PEN", amount="13.00")
    )
    assert list(oracle([row, row]).values()) == [[1, 1300]]
    with pytest.raises(ValueError, match="Colisión"):
        oracle([row, dict(row, cents=50)])


def test_coverage_must_refer_to_the_same_lots_and_plan():
    db = Mock()
    rows = [
        ("batch", "quality", dim, 1, 1, 1, 0, True, 0, "APPROVED")
        for dim in [
            "accuracy",
            "completeness",
            "consistency",
            "validity",
            "timeliness",
            "uniqueness",
        ]
    ]
    db.execute.return_value.fetchall.return_value = rows
    assert len(attestation.quality_evidence(db, "silver", ["batch"])["batch"]["dimensions"]) == 6
    for bad in (
        rows[:-1],
        rows + rows[:1],
        [(*rows[0][:-1], "BLOCKED"), *rows[1:]],
        [(rows[0][0], "other", *rows[0][2:]), *rows[1:]],
    ):
        db.execute.return_value.fetchall.return_value = bad
        with pytest.raises(ValueError):
            attestation.quality_evidence(db, "silver", ["batch"])


def test_catalog_readback_cannot_create_missing_contract(monkeypatch):
    client = Mock()
    for name in ["verify_organization", "verify_vocabulary", "verify_table"]:
        monkeypatch.setattr(results, name, Mock())
    monkeypatch.setattr(results, "cuts", lambda db: {"silver.test": 1})
    client.entity.return_value = dict(id="id", owners=[1], tags=[1], domains=[1], dataProducts=[1])
    client.get.return_value = None
    with pytest.raises(ValueError, match="contrato vigente"):
        results.contracts(Mock(), client, write=False)
    client.put.assert_not_called()


def test_proof_corruption_cannot_be_recertified(monkeypatch):
    db = Mock()
    names = {"silver.settlements": 3}
    monkeypatch.setattr(gate, "resolve", lambda _: dict(release="id", hash=digest(names).hex()))
    evidence = dict(physical={"id": 1}, logical=["one"], business={"owner": "team"})
    monkeypatch.setattr(attestation, "proof", lambda *_: evidence)
    for field in evidence:
        db.execute.return_value.fetchone.return_value = ({**evidence, field: None},)
        with pytest.raises(ValueError, match="alterada"):
            attestation.attest(db, names, {}, {}, write=False)
    db.execute.return_value.fetchone.return_value = (evidence,)
    attestation.attest(db, names, {}, {}, write=False)
    assert all("INSERT" not in call.args[0] for call in db.execute.call_args_list)
