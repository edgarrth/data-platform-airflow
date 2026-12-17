"""Cambio de versión atómico de P29 con las vistas y roles reales."""

from datetime import date
from decimal import Decimal
from uuid import uuid4

import pytest
from pe.axiz.pipelines.jobs.python.processing.plans import digest
from pe.axiz.pipelines.jobs.python.semantic import engine, release
from psycopg.errors import RaiseException
from psycopg.types.json import Jsonb

from infrastructure.init.migrate import migrate
from infrastructure.init.platform import grant_semantic
from scripts.g0_custody import laboratory


def certify_gold(db, transaction, amount, *, extra=None):
    version = uuid4()
    current = dict(business_date="2026-01-02", merchant_id="MER-00001", currency="PEN")
    rows = {
        "fct_payments": dict(
            **current,
            transaction_id=transaction,
            merchant_category="5812",
            status="CAPTURED",
            amount=amount,
        ),
        "fct_authorizations": dict(
            **current, authorization_id=transaction, status="APPROVED", amount=amount
        ),
        "mart_daily_payment_metrics": dict(
            **current,
            captures=1,
            captured_amount=amount,
            authorizations=1,
            approved=1,
            authorization_approval_rate=1,
            average_ticket=amount,
        ),
        "mart_merchant_metrics": dict(
            **current, captures=1, captured_amount=amount, fees=0, net=amount, average_ticket=amount
        ),
        "mart_reconciliation": dict(
            **current, expected_net=amount, reported_net=amount, explained=0, unexplained=0
        ),
        "mart_risk_disputes": dict(**current, captures=1, losses=0, disputed=0, chargeback_rate=0),
        "dim_merchant": dict(
            **current,
            name_synthetic="Comercio del laboratorio",
            mcc="5812",
            status="ACTIVE",
            is_current=True,
        ),
    }
    rows.update(extra or {})
    snapshots = dict.fromkeys(rows, int.from_bytes(version.bytes[:6], "big"))
    counts = dict.fromkeys(rows, 1)
    checksum = digest(snapshots)
    with db.transaction():
        db.execute(
            "INSERT INTO ops.publication_ledger(publication_id,release_id,checksum) VALUES(%s,%s,%s)",
            (version, str(version), checksum),
        )
        db.execute(
            """INSERT INTO ops.gold_release
            (release_id,publication_id,snapshots,counts,status,checksum)
            VALUES(%s,%s,%s,%s,'STAGED',%s)""",
            (version, version, Jsonb(snapshots), Jsonb(counts), checksum),
        )
        for name, row in rows.items():
            db.execute(
                """INSERT INTO gold_store.projection(release_id,dataset,ordinal,payload)
                VALUES(%s,%s,0,%s)""",
                (version, name, Jsonb(row)),
            )
        db.execute(
            """UPDATE ops.gold_release SET status='CERTIFIED',activated_at=clock_timestamp()
            WHERE release_id=%s""",
            (version,),
        )
        db.execute(
            """INSERT INTO ops.active_release(dataset,release_id,publication_id)
            VALUES('payments',%s,%s) ON CONFLICT(dataset) DO UPDATE
            SET release_id=excluded.release_id,publication_id=excluded.publication_id""",
            (str(version), version),
        )


def proposal(db):
    key = release.build(db)
    counts = {
        name: db.execute(f"SELECT count(*) FROM semantic_candidate.{name}").fetchone()[0]
        for name in release.VIEWS
    }
    assert set(counts.values()) == {1}
    refs = {name: {"fixture": name} for name in release.VIEWS}
    release.certify(db, key, counts, refs)
    return key, refs


def published(reader):
    key = reader.execute("SELECT semantic_release_id FROM semantic.release_context").fetchone()[0]
    transactions = reader.execute(
        "SELECT transaction_id,captured_amount FROM semantic.payment_activity"
    ).fetchall()
    for view in release.VIEWS:
        assert reader.execute(f"SELECT count(*) FROM semantic.{view}").fetchone() == (1,)
    return key, transactions


def test_certified_risk_views_keep_observed_and_model_cohorts():
    with (
        laboratory() as lab,
        lab.connection("warehouse", admin=True) as admin,
        lab.connection("warehouse", admin=True) as publisher,
        lab.connection("warehouse", admin=True) as reader,
    ):
        admin.execute(
            "CREATE ROLE semantic_reader NOLOGIN; CREATE ROLE semantic_owner NOLOGIN;"
            "CREATE ROLE semantic_publisher NOLOGIN"
        )
        migrate(admin)
        grant_semantic(admin)
        publisher.execute("SET ROLE semantic_publisher")
        reader.execute("SET ROLE semantic_reader")
        history = dict(
            cohort_date="2026-01-04",
            as_of="2026-05-05",
            horizon_days=90,
            observations=8,
            mature_observations=4,
            adverse_outcomes=1,
            exposure=1000,
            exposure_at_risk=200,
        )
        candidate = str(uuid4())
        metrics = dict(
            model_id="credit_risk_scoring",
            candidate_id=candidate,
            evaluation_revision=1,
            week_start="2026-01-04",
            week_end="2026-01-10",
            as_of="2026-05-05",
            horizon_days=90,
            observations=4,
            mature_observations=4,
            adverse_outcomes=1,
            observed_adverse_rate="0.25",
            scored_exposure=250,
            weighted_probability="0.20",
            expected_loss=20,
            synthetic_lgd="0.40",
            channel="BATCH",
            state="HEALTHY",
        )
        certify_gold(
            admin,
            "fixture-risk",
            10,
            extra={
                "mart_credit_risk_history": history,
                "mart_merchant_risk_history": dict(
                    history, horizon_days=60, merchant_category="5812"
                ),
                "mart_risk_model_metrics": metrics,
            },
        )
        key = release.build(publisher)
        assert reader.execute("SELECT count(*) FROM semantic.credit_risk_metrics").fetchone() == (
            0,
        )
        totals = {name: 1 for name in release.VIEWS}
        totals["credit_risk_metrics"] = 2
        totals["merchant_risk_metrics"] = 1
        references = {name: {"fixture": name} for name in totals}
        assert publisher.execute(
            "SELECT count(*) FROM semantic_candidate.credit_risk_metrics"
        ).fetchone() == (2,)
        release.certify(publisher, key, totals, references)
        release.activate(publisher, key, references)
        observed = reader.execute(
            "SELECT model_version,inference_channel,observed_adverse_rate,weighted_probability,"
            "expected_loss FROM semantic.credit_risk_metrics ORDER BY model_version NULLS FIRST"
        ).fetchall()
        assert observed == [
            (None, None, Decimal("0.25"), None, None),
            (candidate, "BATCH", Decimal("0.25"), Decimal("0.20"), Decimal("20.00")),
        ]
        assert reader.execute(
            "SELECT merchant_category,exposure,exposure_at_risk FROM semantic.merchant_risk_metrics"
        ).fetchall() == [("5812", Decimal(1000), Decimal(200))]
        start, end = date(2026, 1, 1), date(2026, 1, 31)
        for metric, expected in (
            ("credit_observed_default_rate", [(90, date(2026, 1, 4), Decimal("0.25"))]),
            (
                "credit_exposure_weighted_pd",
                [(candidate, "BATCH", 90, date(2026, 1, 4), date(2026, 1, 10), Decimal("0.20"))],
            ),
            ("merchant_cohort_exposure_at_risk", [("5812", 60, date(2026, 1, 4), Decimal("200"))]),
        ):
            intent = engine.Intent(metric, start, end, key, engine.default_grain(metric))
            assert engine.execute(reader, intent, "semantic_reader")["rows"] == expected


def test_rollback_after_switching_pointer_keeps_previous_release():
    with (
        laboratory() as lab,
        lab.connection("warehouse", admin=True) as admin,
        lab.connection("warehouse", admin=True) as publisher,
        lab.connection("warehouse", admin=True) as reader,
    ):
        admin.execute(
            "CREATE ROLE semantic_reader NOLOGIN; CREATE ROLE semantic_owner NOLOGIN;"
            "CREATE ROLE semantic_publisher NOLOGIN"
        )
        migrate(admin)
        grant_semantic(admin)
        publisher.execute("SET ROLE semantic_publisher")
        reader.execute("SET ROLE semantic_reader")

        certify_gold(admin, "fixture-old", 10)
        first, refs = proposal(publisher)
        release.activate(publisher, first, refs)
        former_view = (first, [("fixture-old", Decimal("10.00"))])
        assert published(reader) == former_view

        certify_gold(admin, "fixture-new", 20)
        second, refs = proposal(publisher)
        assert second != first and published(reader) == former_view
        query = """SELECT status,committed_at,published_at FROM ops.semantic_manifest
                   JOIN ops.semantic_release_ledger USING(semantic_release_id)
                   WHERE semantic_release_id=%s"""
        candidate_state = admin.execute(query, (second,)).fetchone()
        assert candidate_state[0] == "CANDIDATE" and candidate_state[2] is None
        admin.execute("""
            CREATE FUNCTION ops.interrupt_publication() RETURNS trigger
            LANGUAGE plpgsql AS $$
            BEGIN
                RAISE EXCEPTION 'fallo inyectado antes del acuse semántico';
            END $$;
            CREATE TRIGGER interrupt_publication
                BEFORE UPDATE OF published_at ON ops.semantic_manifest
                FOR EACH ROW EXECUTE FUNCTION ops.interrupt_publication();
        """)
        with pytest.raises(RaiseException, match="fallo inyectado"):
            release.activate(publisher, second, refs)
        assert published(reader) == former_view
        assert admin.execute(query, (second,)).fetchone() == candidate_state

        admin.execute("DROP TRIGGER interrupt_publication ON ops.semantic_manifest")
        assert release.activate(publisher, second, refs) == second
        assert published(reader) == (second, [("fixture-new", Decimal("20.00"))])
        committed = admin.execute(query, (second,)).fetchone()
        assert committed[0] == "CERTIFIED" and all(committed[1:])
        assert release.activate(publisher, second, refs) == second
        assert admin.execute(query, (second,)).fetchone() == committed
        assert admin.execute("SELECT count(*) FROM ops.semantic_release_ledger").fetchone() == (2,)
