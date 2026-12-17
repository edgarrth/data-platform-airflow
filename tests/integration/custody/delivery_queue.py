"""Un conflicto detiene las revisiones de su serie sin detener otras entregas."""

from contextlib import nullcontext
from datetime import date
from unittest.mock import MagicMock
from uuid import UUID

import pytest
from pe.axiz.pipelines.jobs.python.processing import delivery


def obligation(number, receiver, revision):
    return (
        UUID(int=number),
        receiver,
        "1",
        "baseline",
        "settlements",
        date(2026, 1, 1),
        date(2026, 1, 2),
        revision,
    )


class Registry:
    def __init__(self, states):
        self.states = states

    def execute(self, query):
        assert "FROM control.delivery_registry" in query
        return [(pub, target, state) for (pub, target), state in self.states.items()]


def test_eligible_revisions_only_advance_with_confirmed_ack():
    a1, a2 = obligation(1, "a", 1), obligation(2, "a", 2)
    b1, b2 = obligation(1, "b", 1), obligation(2, "b", 2)
    rows = [a1, a2, b1, b2]
    records = Registry({a1[:2]: "CONFLICT"})
    conflicts = set()
    assert list(delivery.pending(records, rows, conflicts=conflicts)) == [b1]
    assert conflicts == {a1[:2]}
    records.states[b1[:2]] = "DELIVERED"
    assert list(delivery.pending(records, rows)) == [b2]
    records.states[b2[:2]] = "DELIVERED"
    assert not list(delivery.pending(records, rows))
    records.states[a1[:2]] = "DELIVERED"
    assert list(delivery.pending(records, rows)) == [a2]


def test_new_conflict_is_reported_after_serving_other_series(monkeypatch):
    a1, a2 = obligation(1, "a", 1), obligation(2, "a", 2)
    b1, b2 = obligation(1, "b", 1), obligation(2, "b", 2)
    rows = [a1, a2, b1, b2]
    db = MagicMock()
    initial = {row[:2]: "PREPARED" for row in rows}
    registry = Registry(initial)
    attempts = []

    def execute(query, params=None):
        if "pg_advisory_lock" in query:
            return None
        if params is None:
            return registry.execute(query)
        pub, target, signature, fence = params
        assert fence == 0 and signature == b"h" * 32 and initial[pub, target] == "PREPARED"
        initial[pub, target] = "CONFLICT" if "SET state='CONFLICT'" in query else "DELIVERED"
        return MagicMock(rowcount=1)

    def prepare(_, target, storage, row):
        return (row[:2], "/outbound/protected", 1, b"h" * 32, 1, 0)

    def transfer(_, sftp, receipt):
        attempts.append(receipt[0])
        if receipt[0] == a1[:2]:
            raise delivery.Conflict("conflicto sintético")
        return "RECOVERED"

    db.execute.side_effect = execute
    monkeypatch.setattr(delivery, "control", lambda: nullcontext(db))
    monkeypatch.setattr(delivery, "reader", lambda: nullcontext(None))
    monkeypatch.setattr(delivery, "storage", MagicMock())
    monkeypatch.setattr(delivery, "outbound", lambda: nullcontext(None))
    monkeypatch.setattr(delivery, "obligations", lambda *_: rows)
    monkeypatch.setattr(delivery, "prepare", prepare)
    monkeypatch.setattr(delivery, "transfer", transfer)
    monkeypatch.setattr(delivery, "ensure_directory", lambda *_: None)
    with pytest.raises(delivery.Conflict, match="1 revisiones"):
        delivery.deliver()
    assert attempts == [a1[:2], b1[:2], b2[:2]]
    assert initial == {
        a1[:2]: "CONFLICT",
        a2[:2]: "PREPARED",
        b1[:2]: "DELIVERED",
        b2[:2]: "DELIVERED",
    }
