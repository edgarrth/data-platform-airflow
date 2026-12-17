"""Evaluación y outbox M08 con artefactos congelados y PostgreSQL real."""

import gzip
import json
from datetime import datetime, time, timedelta
from hashlib import sha256
from uuid import uuid4
from zoneinfo import ZoneInfo

import pandas as pd
import pytest
from pe.axiz.pipelines.jobs.python.ml import (
    cards,
    lifecycle,
    prediction_resolution,
    realtime_evaluation,
    training,
)
from pe.axiz.pipelines.jobs.python.ml.cohort import mature_week, weekly
from pe.axiz.pipelines.jobs.python.ml.datasets import MODELS, put
from pe.axiz.pipelines.jobs.python.ml.portable import score
from pe.axiz.pipelines.jobs.python.ml.realtime import available as feature_available
from pe.axiz.pipelines.jobs.python.processing.plans import digest
from pe.axiz.pipelines.jobs.python.streaming import predictions
from pe.axiz.simulators.generator.baseline import Baseline
from psycopg.errors import InsufficientPrivilege, RaiseException
from psycopg.types.json import Jsonb

from infrastructure.init.migrate import migrate
from scripts.evidence import ROOT
from scripts.g0_custody import laboratory
from tests.integration.ml.concept_drift import frame
from tests.integration.streaming.retention import storage

BUCKET = "ml-artifacts"
FAMILY = "fraud"
MODEL = MODELS[FAMILY]

__all__ = ["storage"]


def dataset_manifest(storage, dataset, observations):
    layers = {
        "features": [
            "source_id",
            "entity_id",
            "family",
            "t0",
            "observed_at",
            "available_at",
            *training.FEATURES,
        ],
        "labels": ["source_id", "label", "audit_group", "label_available_at"],
    }
    result = {}
    for layer, fields in layers.items():
        rows = observations[fields].to_dict("records")
        payload = b"".join(
            json.dumps(
                {field: None if pd.isna(value) else value for field, value in row.items()},
                default=str,
                allow_nan=False,
                sort_keys=True,
            ).encode()
            + b"\n"
            for row in rows
        )
        reference = put(
            storage,
            BUCKET,
            f"tests/{dataset}/{layer}",
            gzip.compress(payload, mtime=0),
            "rows.jsonl.gz",
        )
        result[layer] = dict(object=reference, count=len(rows))
    return result


def publish_realtime(db, dataset, key, cutoff):
    start, end = mature_week(cutoff - timedelta(days=1), 30)
    features = training.frame(db, dataset, FAMILY, include_feature_hash=True)
    cohort = features[features.t0.between(start, end)]
    model, _ = training.load(db, key)
    _, probabilities = score(model, cohort[training.FEATURES].to_numpy())
    generation = uuid4()
    window = uuid4()
    topic = "risk.predictions.v1"
    proof = digest(["monitoreo", str(window)])
    db.execute(
        """INSERT INTO control.stream_window(window_id,dataset,generation,closed_at,reason)
           VALUES(%s,%s,%s,now(),'VOLUME')""",
        (window, topic, generation),
    )
    db.execute(
        """INSERT INTO control.risk_publication(window_id,owner,dataset,snapshot_id,gold_snapshot_id,input_count,output_count,checksum)
           VALUES(%s,'M07','risk_predictions',42,43,%s,%s,%s)""",
        (window, len(cohort), len(cohort), proof),
    )
    deliveries, references = [], []

    def delivery(offset, pid, instant, probability, row, provenance, *, matching=True):
        position = (generation, topic, 0, offset)
        db.execute(
            """INSERT INTO control.stream_delivery(generation,topic,partition_id,kafka_offset,window_id,manifest,digest,ordinal)
               VALUES(%s,%s,%s,%s,%s,'fixtures/manifest.jsonl',%s,%s)""",
            (*position, window, proof, offset),
        )
        deliveries.append(
            (
                *position,
                pid,
                1,
                key,
                instant,
                "REVIEW" if probability >= model["threshold"] else "PASS",
                probability,
                provenance,
                predictions.POLICY,
            )
        )
        references.append(
            predictions.observation(
                position,
                dict(
                    score=probability,
                    transaction_id=row.entity_id,
                    feature_snapshot_id=str(dataset),
                    feature_hash=row.feature_sha256 if matching else "a" * 64,
                    feature_event_time=feature_available(row.observed_at.isoformat()),
                    available_at=feature_available(row.available_at.isoformat()),
                ),
                provenance,
            )
        )

    for offset, (row, probability) in enumerate(
        zip(cohort.itertuples(), probabilities, strict=True)
    ):
        instant = datetime.combine(row.t0, time(11), tzinfo=ZoneInfo("America/Lima"))
        pid = digest(["REALTIME", str(key), row.entity_id, instant.isoformat()]).hex()
        delivery(offset, pid, instant, float(probability), row, proof, matching=offset != 2)
    predictions.register(db, deliveries, [], references)
    assert len(deliveries) == len(cohort) and len(cohort) > 100

    def dispute(offset):
        _, _, _, _, pid, _, _, instant, _, value, _, _ = deliveries[offset]
        delivery(
            len(deliveries), pid, instant, value, cohort.iloc[offset], digest(["divergent", offset])
        )
        assert (pid, 1) in predictions.register(db, deliveries[-1:], [], references[-1:])

    dispute(0)
    return len(cohort), lambda: dispute(1)


def verify_resolution(db, candidate):
    prediction, revision, receipt, score_value = db.execute(
        """SELECT d.prediction_id,d.revision,d.receipt,d.score
           FROM ml_control.model_prediction_index i
           JOIN ml_control.prediction_delivery d USING(prediction_id,revision,candidate_id)
           WHERE i.status='DISPUTED' AND i.candidate_id=%s ORDER BY d.receipt LIMIT 1""",
        (candidate,),
    ).fetchone()
    approval = str(uuid4())
    with db.transaction():
        db.execute("SET LOCAL SESSION AUTHORIZATION ml_validator")
        db.execute(
            """INSERT INTO ml_control.prediction_resolution_approval
               (approval_id,prediction_id,previous_revision,source_receipt,reason)
               VALUES(%s,%s,%s,%s,'Observación original verificada')""",
            (approval, prediction, revision, receipt),
        )
        db.execute("RESET SESSION AUTHORIZATION")
    with db.transaction():
        db.execute("SET LOCAL SESSION AUTHORIZATION ingest")
        with pytest.raises(PermissionError):
            prediction_resolution.recalculate(db, str(uuid4()))
        with (
            pytest.raises(RaiseException, match="artefacto, las features o el umbral"),
            db.transaction(),
        ):
            db.execute(
                """INSERT INTO ml_control.prediction_resolution
                   (approval_id,score,decision,artifact_sha256,feature_sha256)
                   VALUES(%s,0.5,'PASS',%s,%s)""",
                (approval, bytes(32), bytes(32)),
            )
        assert prediction_resolution.recalculate(db, approval) == approval
        assert prediction_resolution.recalculate(db, approval) == approval
        assert db.execute(
            "SELECT score::double precision FROM ml_control.prediction_resolution WHERE approval_id=%s",
            (approval,),
        ).fetchone()[0] == pytest.approx(float(score_value), abs=1e-9)
        assert db.execute(
            "SELECT revision,status FROM ml_control.model_prediction_index WHERE prediction_id=%s",
            (prediction,),
        ).fetchall() == [(revision, "DISPUTED")]
        db.execute("RESET SESSION AUTHORIZATION")


def evaluate(db, storage, observations, dataset, key, artifact, cutoffs, *, corrected=None):
    refs = dict(scenario="monitoring_fixture")
    manifest = dataset_manifest(storage, dataset, observations)
    with db.transaction(force_rollback=True):
        db.execute(
            "INSERT INTO ml_control.dataset(dataset_id,step,refs,manifest,checksum) VALUES(%s,'M01',%s,%s,%s)",
            (dataset, Jsonb(refs), Jsonb(manifest), digest([refs, manifest])),
        )
        db.execute(
            """INSERT INTO ml_control.candidate(candidate_id,model_id,dataset_id,trainer,artifact_key,sha256,manifest)
            VALUES(%s,%s,%s,'fixture_trainer',%s,%s,%s)""",
            (
                key,
                MODEL,
                dataset,
                artifact["artifact"]["key"],
                bytes.fromhex(artifact["artifact"]["sha256"]),
                Jsonb(artifact),
            ),
        )
        validation = training.validate(db, key)
        assert db.execute(
            "SELECT decision FROM ml_control.validation WHERE validation_id=%s", (validation,)
        ).fetchone() == ("APPROVED",)
        approval = uuid4()
        db.execute("SET LOCAL SESSION AUTHORIZATION ml_validator")
        db.execute(
            """INSERT INTO ml_control.approval(approval_id,validation_id,reason,expected_generation)
            VALUES(%s,%s,'Evaluación aislada de deriva',0)""",
            (approval, validation),
        )
        db.execute("RESET SESSION AUTHORIZATION")
        db.execute(
            "INSERT INTO ml_control.governance(candidate_id,entity_id,sha256) VALUES(%s,%s,%s)",
            (key, uuid4(), bytes.fromhex(artifact["artifact"]["sha256"])),
        )
        assert lifecycle.activate(db, str(approval)) == str(key)

        def monitor(stamp):
            with db.transaction():
                db.execute("SET LOCAL SESSION AUTHORIZATION ingest")
                state = lifecycle.monitor(db, "M08", stamp)
                db.execute("RESET SESSION AUTHORIZATION")
                return state

        identities = set(observations["source_id"])
        cohorts = [weekly(observations, identities, cutoff, 30)[1] for cutoff in cutoffs]
        for day in sorted(set(observations["t0"])):
            if not any(c["week_start"] <= day.isoformat() <= c["week_end"] for c in cohorts):
                continue
            batch = lifecycle.batch(db, MODEL, key, day)
            db.execute(
                "INSERT INTO ml_control.batch_commit(batch_id,snapshot_id) VALUES(%s,17)", (batch,)
            )

        reports = {}
        realtime = publish_realtime(db, dataset, key, cutoffs[0]) if corrected is not None else None
        if realtime:
            verify_resolution(db, key)
        for cutoff, cohort in zip(cutoffs, cohorts, strict=True):
            stamp = cutoff.isoformat() + "T06:00:00-05:00"
            state = monitor(stamp)
            assert monitor(stamp) == state
            [[result]] = db.execute(
                "SELECT result FROM ml_control.evaluation WHERE process='M08' AND as_of=%s",
                (stamp,),
            ).fetchall()
            [[event]] = db.execute(
                """SELECT payload FROM control.metadata_outbox WHERE event_type='ML_EVALUATION'
                   AND (payload->>'as_of')::timestamptz=%s""",
                (stamp,),
            ).fetchall()
            assert event["result_sha256"] == digest(result).hex()
            scope = result["prediction_coverage"]
            assert scope["BATCH"]["disputed"] == 0
            if cutoff == cutoffs[0] and realtime:
                assert scope["REALTIME"]["identities"] == realtime[0]
                assert scope["REALTIME"]["disputed"] == 1
                rt = result["realtime_performance"]
                assert rt["evaluation_status"] == "EVALUATED"
                assert rt["eligible"] == realtime[0] - 1
                assert rt["snapshots"] == ["43"]
                assert rt["count"] > 100 and rt["unbound"] == 1
                [positions] = db.execute(
                    "SELECT realtime_positions FROM ml_control.evaluation_input WHERE candidate_id=%s AND as_of=%s",
                    (key, stamp),
                ).fetchone()
                transported = [
                    dict(position, receipt=8000 + i, snapshot_id=9000)
                    for i, position in enumerate(positions)
                ]
                assert realtime_evaluation.manifest_sha256(transported) == rt["manifest_sha256"]
                dashboard = json.loads(
                    (
                        ROOT
                        / "infrastructure/config/grafana/dashboards/edep-model-performance-risk.json"
                    ).read_text()
                )
                panel_sql = dashboard["panels"][-1]["targets"][0]["rawSql"]
                query = panel_sql.replace("${channel:sqlstring}", "'BATCH','REALTIME'").replace(
                    "$__timeFilter(e.as_of)", "e.as_of=%s"
                )
                reported = {row[3]: row[4:6] for row in db.execute(query, (stamp,))}
                assert reported == {
                    "BATCH": (result["state"], result["count"]),
                    "REALTIME": (rt["state"], rt["count"]),
                }
                realtime[1]()
                assert monitor(stamp) == state
            else:
                assert set(scope) == {"BATCH"}
            assert result["eligible"] == cohort["eligible"] == 300
            assert result["snapshots"] == ["17"]
            reports[cutoff] = result
        assert db.execute(
            "SELECT count(*) FROM ml_control.evaluation WHERE process='M08'"
        ).fetchone() == (len(cutoffs),)
        if corrected is not None:
            replacement, approval = uuid4(), uuid4()
            revised_manifest = dataset_manifest(storage, replacement, corrected)
            assert (
                revised_manifest["features"]["object"]["sha256"]
                == manifest["features"]["object"]["sha256"]
            )
            db.execute(
                """INSERT INTO ml_control.dataset(dataset_id,step,refs,manifest,checksum)
                   VALUES(%s,'M01',%s,%s,%s)""",
                (
                    replacement,
                    Jsonb(refs),
                    Jsonb(revised_manifest),
                    digest([refs, revised_manifest]),
                ),
            )
            first = cutoffs[0].isoformat() + "T06:00:00-05:00"
            late_batch = uuid4()
            prediction_id = db.execute(
                "SELECT positions->0->>'prediction_id' FROM ml_control.evaluation_input WHERE candidate_id=%s AND as_of=%s",
                (key, first),
            ).fetchone()[0]
            db.execute(
                """INSERT INTO ml_control.batch_manifest(batch_id,candidate_id,generation,decision_at,total,payload_hash)
                   SELECT %s,p.candidate_id,b.generation,b.decision_at+interval '1 second',1,%s
                   FROM ml_control.prediction p JOIN ml_control.batch_manifest b USING(batch_id)
                   WHERE p.prediction_id=%s AND p.revision=1""",
                (late_batch, digest(["late", prediction_id]), prediction_id),
            )
            db.execute(
                """INSERT INTO ml_control.prediction(prediction_id,revision,model_id,candidate_id,source_id,t0,
                                                      score,decision,feature_snapshot_id,batch_id)
                   SELECT prediction_id,2,model_id,candidate_id,source_id,t0,0.99,'REVIEW',feature_snapshot_id,%s
                   FROM ml_control.prediction WHERE prediction_id=%s AND revision=1""",
                (late_batch, prediction_id),
            )
            db.execute(
                "INSERT INTO ml_control.batch_commit(batch_id,snapshot_id) VALUES(%s,18)",
                (late_batch,),
            )
            args = (approval, dataset, replacement, first, "Corrección sintética de etiquetas")
            statement = "SELECT ml_control.approve_label_release(%s,%s,%s,%s,%s)"
            with pytest.raises(InsufficientPrivilege), db.transaction():
                db.execute("SET LOCAL SESSION AUTHORIZATION ingest")
                db.execute(statement, args)
            db.execute("SET LOCAL SESSION AUTHORIZATION ml_validator")
            assert db.execute(statement, args).fetchone() == (approval,)
            assert db.execute(statement, args).fetchone() == (approval,)
            db.execute("RESET SESSION AUTHORIZATION")
            assert monitor(first)[MODEL] == "CRITICAL"
            assert monitor(first)[MODEL] == "CRITICAL"
            original, revision = db.execute(
                """SELECT revision,previous_revision,label_release_id,result FROM ml_control.evaluation
                   WHERE process='M08' AND as_of=%s ORDER BY revision""",
                (first,),
            ).fetchall()
            assert original[:3] == (1, None, None) and original[3] == reports[cutoffs[0]]
            assert revision[:3] == (2, 1, approval)
            assert revision[3]["manifest_sha256"] == original[3]["manifest_sha256"]
            assert revision[3]["snapshots"] == original[3]["snapshots"] == ["17"]
            assert revision[3]["label_version"] == str(approval)
            assert (
                revision[3]["realtime_performance"]["manifest_sha256"]
                == original[3]["realtime_performance"]["manifest_sha256"]
            )
            assert revision[3]["realtime_performance"]["state"] == "CRITICAL"
            assert db.execute(
                """SELECT count(*) FROM control.metadata_outbox
                   WHERE event_type='ML_EVALUATION' AND (payload->>'as_of')::timestamptz=%s""",
                (first,),
            ).fetchone() == (2,)
            with db.transaction():
                db.execute("SET LOCAL SESSION AUTHORIZATION ingest")
                description, pending = cards.render(db, MODEL)
                db.execute("RESET SESSION AUTHORIZATION")
            assert len(set(pending)) == len(pending) == len(cutoffs) + 1
            for row in (original, revision):
                text = f"revisión {row[0]}, {row[3]['state']} ({digest(row[3]).hex()})"
                assert description.count(text) == 1
            with pytest.raises(RaiseException, match="inmutable"), db.transaction():
                db.execute(
                    "UPDATE ml_control.evaluation SET result='{}' WHERE process='M08' AND as_of=%s",
                    (first,),
                )
            with pytest.raises(InsufficientPrivilege), db.transaction():
                db.execute("SET LOCAL SESSION AUTHORIZATION ingest")
                db.execute("UPDATE ml_control.evaluation_input SET positions='[]'")
        return reports, manifest["features"]["object"]["sha256"]


def test_m08_persists_drift_with_frozen_scores(storage, monkeypatch):
    storage.create_bucket(Bucket=BUCKET)
    monkeypatch.setattr(training, "storage", lambda: storage)
    monkeypatch.setattr(prediction_resolution, "storage", lambda: storage)
    monkeypatch.setattr(storage, "close", lambda: None)
    standard = Baseline(seed=20261213, scale="small", scenario="risk_stress_v1")
    shifted = Baseline(seed=standard.seed, scale=standard.scale, scenario="risk_concept_drift_v1")
    baseline, drift = frame(standard), frame(shifted)
    dataset, key = uuid4(), uuid4()
    blob, metadata = training.fit(baseline, FAMILY)
    reference = put(storage, BUCKET, f"{MODEL}/{key}", blob, "model.skops")
    artifact = dict(metadata, artifact=reference, dataset=str(dataset), candidate=str(key))
    artifact["manifest_object"] = put(
        storage,
        BUCKET,
        f"{MODEL}/{key}",
        json.dumps(artifact, sort_keys=True).encode(),
        "manifest.json",
    )
    cutoffs = sorted(standard.start - timedelta(weeks=week) for week in (0, 3, 6, 9, 10, 11))
    with laboratory() as lab, lab.connection("platform_control", admin=True) as db:
        migrate(db)
        db.execute("""
            CREATE ROLE ml_validator NOLOGIN;
            GRANT USAGE ON SCHEMA control TO ingest;
            GRANT SELECT,INSERT ON control.metadata_outbox TO ingest;
        """)
        db.execute((ROOT / "infrastructure/init/ml_privileges.sql").read_text())
        before, features = evaluate(
            db,
            storage,
            baseline,
            dataset,
            key,
            artifact,
            cutoffs,
            corrected=drift,
        )
        after, shifted_features = evaluate(db, storage, drift, dataset, key, artifact, cutoffs)
    assert features == shifted_features
    results = []
    for cutoff in cutoffs:
        prior, current = before[cutoff], after[cutoff]
        assert prior["artifact_sha256"] == current["artifact_sha256"] == sha256(blob).hexdigest()
        assert prior["manifest_sha256"] == current["manifest_sha256"]
        assert prior["coverage"] == current["coverage"]
        assert (prior["state"], current["state"]) == ("HEALTHY", "CRITICAL")
        results.append(
            dict(
                as_of=str(cutoff),
                artifact=prior["artifact_sha256"],
                scores=prior["manifest_sha256"],
                observations=prior["eligible"],
                coverage=prior["coverage"],
                baseline=prior["state"],
                drifted=current["state"],
            )
        )
    print(json.dumps(results))
