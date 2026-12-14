"""Controles de publicación y recuperación que deben fallar de forma segura."""

from copy import deepcopy
from unittest.mock import Mock

import duckdb
import pytest
from pe.axiz.pipelines.jobs.python.governance import column_checks as dq
from pe.axiz.pipelines.jobs.python.governance import insights
from pe.axiz.semantic.authoring.__main__ import export, plan, unique

from scripts.restore_drill import compare


def test_semantic_contract_no_sql_import():
    doc = export()
    assert plan(doc)["compatible"]
    changed = deepcopy(doc)
    changed["views"]["payment_activity"][1]["merchant_id"][1] = "integer"
    assert plan(changed)["changes"] == ["views.payment_activity"]
    changed = deepcopy(doc)
    changed["metrics"]["captured_payment_volume"]["query"] = "select 1"
    assert not plan(changed)["compatible"]
    with pytest.raises(ValueError):
        unique([("version", "a"), ("version", "b")])


def test_restore_rejects_content_changes_at_same_count():
    assert compare("t|3|1|2", "t|3|1|2")["rows"] == 3
    with pytest.raises(ValueError):
        compare("t|3|1|2", "t|3|1|4")


def test_geographic_radius_and_invalid_codes():
    assert dq.located("TERM-000026", "LOC-1")
    assert not dq.located("TERM-000026", "LOC-2")
    assert not dq.located("TERM-000026", "LOC-25")
    assert not dq.located(None, "LOC-1")
    assert dq.distance(0, 0, 0, 1) == pytest.approx(111195, abs=1)
    with pytest.raises(ValueError):
        dq.distance(100, 0, 0, 0)


def test_invalid_payment_triggers_each_column_control():
    with duckdb.connect(config=dict(threads=1)) as conn:
        conn.execute("""CREATE TABLE payments AS SELECT * FROM (VALUES
            ('bad',-10000.0,NULL,'USD','CAPTURED',NULL,'1234567890123',2),
            ('short',30000.0,NULL,'USD','VOID',NULL,'1234567890123',2),
            ('bad',1.0,NULL,'XXX','VOID',NULL,'x',2))
            AS p(merchant_id,amount,authorization_id,currency,status,transaction_id,card_id,authorized_amount)""")
        _, results = dq.payments(conn, "payments", 10, 3)
        assert set(results) == set(dq.RULES) - {9}
        assert all(errors > 0 for _, errors in results.values())
        with pytest.raises(ValueError):
            dq.payments(conn, "payments", 10, 4)


def test_refuse_stale_or_failed_insights(monkeypatch):
    client = Mock()
    client.entity.return_value = dict(id="app", enabled=True)
    monkeypatch.setattr(insights, "check_goals", lambda *args: {})
    old = dict(startTime=100, endTime=105, status="success")
    client.get.side_effect = [
        dict(data=[old]),
        dict(
            data=[
                dict(
                    old,
                    startTime=110,
                    endTime=120,
                    runType="OnDemandJob",
                    appId="app",
                    status="failed",
                )
            ]
        ),
    ]
    with pytest.raises(ValueError, match="satisfactoria"):
        insights.refresh(client)
    client.get.side_effect = None
    client.get.return_value = dict(data=[old])
    with pytest.raises(TimeoutError):
        insights.refresh(client, timeout=0)
    assert insights.RULE["condition"] == "isOwner()"
    assert insights.RULE["operations"] == ["Trigger"]
