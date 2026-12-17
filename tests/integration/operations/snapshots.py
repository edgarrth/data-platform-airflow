"""Inventario de O01 en PostgreSQL y RustFS privados del ensayo."""

import csv
import io
import json
from contextlib import closing
from datetime import UTC, datetime

import pytest
from botocore.exceptions import ClientError
from pe.axiz.pipelines.jobs.python.operations import mesh, policy, snapshots

from infrastructure.init.migrate import migrate
from infrastructure.init.platform import session
from scripts.evidence import ROOT
from scripts.g0_custody import laboratory
from scripts.lakehouse import catalog
from tests.integration.streaming.retention import storage

__all__ = ["storage"]


def test_inventory_lock_serializes_publication_and_retention():
    with (
        laboratory() as lab,
        lab.connection("platform_control", admin=True) as publisher,
        lab.connection("platform_control", admin=True) as retention,
    ):
        statement = "SELECT pg_try_advisory_xact_lock(hashtextextended(%s,0))"
        with publisher.transaction(), retention.transaction():
            snapshots.lock_inventory(publisher, "manual__same")
            assert retention.execute(
                statement, ("edep.o01.inventory:manual__same",)
            ).fetchone() == (False,)
            assert retention.execute(
                statement, ("edep.o01.inventory:manual__different",)
            ).fetchone() == (True,)
        assert retention.execute(statement, ("edep.o01.inventory:manual__same",)).fetchone() == (
            True,
        )


def test_publishes_each_registered_dag_with_idempotent_objects(storage, monkeypatch, tmp_path):
    with laboratory() as lab, lab.connection("platform_control", admin=True) as db:
        migrate(db)
        storage.create_bucket(Bucket=snapshots.BUCKET)
        monkeypatch.setattr(catalog, "STORAGE", storage.meta.endpoint_url)
        admin = dict(
            AccessKeyId=(tmp_path / "rustfs_access").read_text(),
            SecretAccessKey=(tmp_path / "rustfs_secret").read_text(),
        )
        auth = session(admin, "operations", ["artifacts/operations"])
        context = {
            "AccessKeyId": auth["login"],
            "SecretAccessKey": auth["password"],
            "SessionToken": auth["extra"]["session_token"],
        }
        config = ROOT / "pipelines/config"
        settings, state = policy.load(db, None, "scheduled__inventory", config)
        inventory = {
            dag: dict(
                meshes=["mesh_operations"],
                owners=["operations_owner"],
                paused=False,
                schedule=None,
                next_run=None,
                url=f"http://127.0.0.1:8080/dags/{dag}",
                history=[],
            )
            for dag in settings.effective
        }
        now = datetime.now(UTC).isoformat()
        dag = "historical_reprocessing"
        inventory[dag]["history"].append(
            dict(
                dag_run_id="=untrusted",
                run_type="manual",
                state="success",
                run_after=now,
                queued_at=now,
                start_date=now,
                end_date=now,
                url=inventory[dag]["url"],
            )
        )
        monkeypatch.setattr(mesh, "collect", lambda pending=(): inventory)
        result = mesh.observe(db, "scheduled__inventory", settings, state)
        assert result["inventory_status"] == "OBSERVED"
        assert result["observed_dags"] == 50 and result["dags_with_runs"] == 1
        snapshot = snapshots.read(db, "scheduled__inventory")
        inventory.pop(dag)
        assert mesh.observe(db, "scheduled__inventory", settings, state) == result
        assert snapshots.read(db, "scheduled__inventory") == snapshot
        degraded = mesh.observe(db, "scheduled__incomplete", settings, state)
        assert degraded["inventory_status"] == "DEGRADED" and degraded["inventory_issues"] == 1
        assert degraded["registered_observed_dags"] == 49
        partial = snapshots.read(db, "scheduled__incomplete")
        assert partial["missing_registered_dags"] == [dag]
        last = dict(zip(snapshots.COLUMNS, list(snapshots.table(partial))[-1], strict=True))
        assert last["dag_id"] == dag and last["inventory_issue_codes"] == "MISSING_IN_AIRFLOW"

        with closing(catalog.storage(context)) as worker:
            report = snapshots.publish(worker, snapshot)
            assert snapshots.publish(worker, snapshot) == report
            key = report["json"]["uri"].removeprefix("s3://artifacts/")
            with pytest.raises(ValueError, match="contenido divergente"):
                snapshots.preserve(worker, key, b"other", "application/json")
            with pytest.raises(ClientError) as failure:
                worker.delete_object(Bucket=snapshots.BUCKET, Key=key)
            assert failure.value.response["ResponseMetadata"]["HTTPStatusCode"] == 403
            with pytest.raises(ClientError) as failure:
                worker.put_object(Bucket=snapshots.BUCKET, Key="unrelated/fixture.json", Body=b"{}")
            assert failure.value.response["ResponseMetadata"]["HTTPStatusCode"] == 403
        assert report["rows"] == 50 and report["as_of"] == result["as_of"]

        def read_object(ref):
            key = ref["uri"].removeprefix("s3://artifacts/")
            return storage.get_object(Bucket=snapshots.BUCKET, Key=key)["Body"].read()

        stored = json.loads(read_object(report["json"]))
        assert len(stored["dags"]) == 50
        assert stored["dags"][dag]["history"][0]["dag_run_id"] == "=untrusted"
        rows = list(csv.DictReader(io.StringIO(read_object(report["csv"]).decode())))
        assert len(rows) == 50
        assert next(item["run_id"] for item in rows if item["dag_id"] == dag) == "'=untrusted"
        assert json.loads(read_object(report["json"])) == stored
