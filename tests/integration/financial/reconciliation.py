"""Migración y confirmación de P15 con PostgreSQL aislado."""

from uuid import uuid4

import pytest
from pe.axiz.pipelines.jobs.python.processing import financial
from pe.axiz.pipelines.jobs.python.processing.plans import digest
from psycopg.errors import RaiseException
from psycopg.types.json import Jsonb

from scripts.evidence import ROOT
from scripts.g0_custody import laboratory

MIGRATIONS = ROOT / "infrastructure/init/migrations/platform_control"


def publish(db, dataset, name, parent=None, *, mature=True):
    plan = uuid4()
    cut = dict(snapshots={"payments": parent} if parent else {})
    snapshots = {dataset: name}
    db.execute(
        "INSERT INTO control.silver_plan(plan_id,dataset,inputs,input_hash) VALUES (%s,%s,%s,%s)",
        (plan, dataset, Jsonb(cut), digest(snapshots)),
    )
    db.execute(
        """INSERT INTO control.silver_commit(plan_id,snapshots,counts,checksum,committed_at)
        VALUES (%s,%s,'{}',%s,clock_timestamp()-make_interval(mins=>%s))""",
        (plan, Jsonb(snapshots), digest(snapshots), 5 if mature else 0),
    )
    return str(plan)


def test_recoverable_cut_and_immutable_acknowledgement():
    with laboratory() as lab, lab.connection("platform_control", admin=True) as db:
        db.execute("CREATE SCHEMA control; CREATE SCHEMA ops_reporting")
        for version in ("V0017", "V0018"):
            db.execute(next(MIGRATIONS.glob(version + "*.sql")).read_text())
        legacy_cut = dict(
            payments=publish(db, "payments", "payments_legacy"),
            settlements=publish(db, "settlements", "settlements_legacy", "payments_legacy"),
        )
        legacy = financial.save(db, legacy_cut, {"issues": []})
        db.execute(
            """INSERT INTO control.gold_candidate
            (release_id,reconciliation_id,silver,input_hash,snapshots,built_at)
            VALUES (%s,%s,'{}',%s,'{}',clock_timestamp())""",
            (uuid4(), legacy, digest(legacy_cut)),
        )
        db.execute(next(MIGRATIONS.glob("V0038*.sql")).read_text())
        db.execute("""
            GRANT USAGE ON SCHEMA control TO ingest;
            GRANT SELECT,INSERT ON control.silver_plan,control.silver_commit,
                control.financial_reconciliation TO ingest;
            GRANT SELECT ON control.gold_candidate TO ingest;
            GRANT UPDATE(emitted_at) ON control.financial_reconciliation TO ingest;
            SET ROLE ingest;
        """)
        assert financial.pending_cut(db) is None
        assert not financial.can_publish(db, legacy_cut, legacy)
        assert financial.reconciliation_state(db, legacy_cut)[2:] == (None, True)

        cut = dict(
            payments=publish(db, "payments", "payments_current"),
            settlements=publish(db, "settlements", "settlements_current", "payments_current"),
        )
        assert financial.pending_cut(db) == cut
        assert financial.ready_cut(db, {"recovery_cut": legacy_cut}) is None
        assert financial.ready_cut(db, {"recovery_cut": cut}) == financial.ready_cut(db, {})
        key = financial.save(db, cut, {"issues": []})
        assert financial.save(db, cut, {"issues": []}) == key
        assert financial.can_publish(db, cut, key)
        assert not financial.can_publish(db, cut, str(uuid4()))
        assert not financial.can_publish(db, cut, legacy)
        assert financial.confirm_publication(db, key) == financial.confirm_publication(db, key)
        assert not financial.can_publish(db, cut, key)
        assert financial.pending_cut(db) is None
        with pytest.raises(RaiseException, match="inmutable"):
            db.execute(
                "UPDATE control.financial_reconciliation SET emitted_at=NULL WHERE reconciliation_id=%s",
                (key,),
            )

        newer = dict(
            payments=publish(db, "payments", "payments_newer", mature=False),
            settlements=publish(db, "settlements", "settlements_newer", "payments_newer"),
        )
        assert not financial.can_publish(db, cut, key)
        assert financial.ready_cut(db, {"recovery_cut": cut}) is None
        assert financial.ready_cut(db, {}) == newer
        assert financial.pending_cut(db) is None
        with pytest.raises(ValueError, match="Diferencias de conciliación"):
            financial.save(db, newer, {"issues": ["fixture"]})
        refused = str(financial.reconciliation_state(db, newer)[0])
        assert not financial.can_publish(db, newer, refused)
        with pytest.raises(ValueError, match="aprobada"):
            financial.confirm_publication(db, refused)
