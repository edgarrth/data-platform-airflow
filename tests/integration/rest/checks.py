"""P08 en los wheels instalados. Ensayos negativos de contrato y persistencia."""

import json
from datetime import UTC, date, datetime, timedelta

import httpx
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from pe.axiz.pipelines.jobs.python.ingestion import bronze, customer_fx
from pe.axiz.pipelines.jobs.python.ingestion.reference_api import ContractError, pages
from pe.axiz.simulators.api.references import reference_router
from pe.axiz.simulators.generator.references import seed_file

from scripts.g0_custody import laboratory
from scripts.g0_rest import running_sources

WINDOW = {"since": None, "until": "2026-02-10T00:00:00+00:00", "seed_id": "test"}


def test_simulator_cursor_scope(tmp_path):
    app = FastAPI()
    seed = tmp_path / "seed.json"
    bearer = "a" * 40
    app.include_router(reference_router(seed, bearer))
    with TestClient(app) as client:
        assert client.get("/health/ready").status_code == 503
        expected = seed_file(seed, date(2026, 1, 1), seed=32, customers=12)
        assert client.get("/health/ready").json()["seed_id"] == expected
        client.headers["Authorization"] = "Bearer " + bearer
        page = client.get("/v1/customers", params={"limit": 5}).json()
        cursor = page["next_cursor"]
        assert len(page["items"]) == 5 and cursor
        for url, params in [
            ("customers", {"limit": 4}),
            ("fx-rates", {"limit": 5}),
            ("customers", {"limit": 5, "since": "2026-01-05T00:00:00Z"}),
        ]:
            assert client.get("/v1/" + url, params={**params, "cursor": cursor}).status_code == 400
        assert client.get("/v1/customers", params={"limit": 5, "cursor": cursor}).status_code == 200
        assert (
            client.get("/v1/customers", params={"until": "2026-01-02T13:00:00Z"}).json()["total"]
            == 1
        )


@pytest.mark.parametrize("code", [400, 401, 403, 404, 302])
def test_non_retryable(code):
    calls = []

    def reject(request):
        calls.append(request)
        return httpx.Response(code)

    with (
        httpx.Client(transport=httpx.MockTransport(reject), base_url="http://origin") as client,
        pytest.raises(ContractError),
    ):
        list(pages(client, "customers", WINDOW))
    assert len(calls) == 1


def test_cursor_loop():
    counter = 0

    def respond(request):
        nonlocal counter
        counter += 1
        row = {
            "business_id": str(counter),
            "updated_at": "2026-01-01T12:00:00Z",
            "customer_ref": "ref",
            "segment": "retail",
            "country": "PE",
            "business_date": "2026-01-01",
        }
        return httpx.Response(
            200, json={"items": [row], "next_cursor": "same", "total": 9, "seed_id": "test"}
        )

    with (
        httpx.Client(transport=httpx.MockTransport(respond), base_url="http://origin") as client,
        pytest.raises(ContractError, match="cursor"),
    ):
        list(pages(client, "customers", WINDOW, limit=1))
    assert counter == 2


def test_atomic_commit_and_fencing():
    with (
        laboratory() as lab,
        lab.connection("platform_control") as control,
        lab.connection("warehouse") as warehouse,
        running_sources(lab, control, warehouse) as (s3, seed, api, _),
    ):
        api.headers["Authorization"] = "Bearer " + (lab.private / "source_token").read_text()
        original = bronze.resolve(control, "test", seed)
        assert original == bronze.resolve(control, "test", seed)
        with pytest.raises(bronze.StaleAttempt):
            bronze.resolve(control, "concurrent", seed)
        control.execute("UPDATE control.data_batch SET lease_until=now()-interval '1 second'")
        current = bronze.resolve(control, "test", seed)
        assert current["until"] == original["until"] and current["fence"] == 2
        with pytest.raises(bronze.StaleAttempt):
            bronze.renew(control, original)
        refs = [
            customer_fx.extract(control, api, s3, current, r) for r in ("customers", "fx-rates")
        ]
        with pytest.raises(ContractError):
            customer_fx.verify(control, s3, current, refs[:1])
        with pytest.raises(ContractError):
            customer_fx.verify(control, s3, current, [refs[0], {**refs[1], "sha256": "0" * 64}])
        observations = customer_fx.verify(control, s3, current, refs)
        manifest = customer_fx.preserve(control, s3, current, refs, observations)
        assert customer_fx.preserve(control, s3, current, refs, observations) == manifest
        control.execute(
            "ALTER TABLE control.metadata_outbox ADD CONSTRAINT fail_write CHECK (false)"
        )
        import psycopg

        with pytest.raises(psycopg.errors.CheckViolation):
            customer_fx.publish(control, s3, current, manifest)
        assert control.execute("""
            SELECT (SELECT count(*) FROM control.pipeline_checkpoint),
                   (SELECT count(*) FROM control.data_publication),
                   (SELECT count(*) FROM control.metadata_outbox)
        """).fetchone() == (0, 0, 0)
        control.execute("ALTER TABLE control.metadata_outbox DROP CONSTRAINT fail_write")
        result = customer_fx.publish(control, s3, current, manifest)
        retry = bronze.resolve(control, "test", seed)
        assert retry["committed"]
        assert customer_fx.publish(control, s3, retry, manifest) == result
        assert customer_fx.check_asset(control, s3, retry, result) == result
        assert json.loads(customer_fx.load(s3, retry, result))["observations"] == observations
        assert control.execute("""
            SELECT (SELECT count(*) FROM control.pipeline_checkpoint),
                   (SELECT count(*) FROM control.data_publication),
                   (SELECT count(*) FROM control.metadata_outbox)
        """).fetchone() == (1, 1, 1)
        following = bronze.resolve(control, "next", seed)
        assert datetime.fromisoformat(following["since"]) == datetime.fromisoformat(
            current["until"]
        ) - timedelta(minutes=15)
        assert datetime.fromisoformat(following["until"]) <= datetime.now(UTC)
