"""Perfiles externos seguros y evidencia de G03."""

from copy import deepcopy
from unittest.mock import Mock

import duckdb
import pytest
from pe.axiz.pipelines.jobs.python.governance import catalog, gate, profiling
from requests import ConnectionError, HTTPError, ReadTimeout


def test_catalog_startup_retries_transient_login_only(monkeypatch):
    session = Mock(headers={})
    auth = Mock()
    auth.json.return_value = {"accessToken": "test-token"}
    session.post.side_effect = [ReadTimeout(), ConnectionError(), auth]
    delay = Mock()
    monkeypatch.setattr(catalog.requests, "Session", lambda: session)
    monkeypatch.setattr(catalog.time, "sleep", delay)
    client = catalog.Catalog("fixture", b"fixture", login_attempts=4)
    assert session.headers == {"Authorization": "Bearer test-token"}
    assert session.post.call_count == 3 and delay.call_count == 2
    client.close()
    session.close.assert_called_once()


def test_catalog_authorization_failure_is_not_retried(monkeypatch):
    session = Mock()
    session.post.return_value.raise_for_status.side_effect = HTTPError("403")
    monkeypatch.setattr(catalog.requests, "Session", lambda: session)
    with pytest.raises(HTTPError, match="403"):
        catalog.Catalog("fixture", b"fixture", login_attempts=4)
    session.post.assert_called_once()
    session.close.assert_called_once()


@pytest.fixture
def connection():
    with duckdb.connect(config={"threads": 1}) as conn:
        conn.execute("""CREATE TABLE settlements (
          gross_amount DECIMAL(12,2),fee DECIMAL(12,2),net_amount DECIMAL(12,2),
          business_date DATE,currency VARCHAR,beneficiary_account_ciphertext VARCHAR)""")
        yield conn


def test_profile_keeps_snapshot_exact_and_excludes_values(connection):
    connection.execute("""INSERT INTO settlements VALUES
       (5,1,4,'2026-01-01','PEN','never-send'),(7,NULL,7,'2026-01-01','PEN','secret')""")
    snap = (1 << 62) + 1
    report = profiling.aggregate(connection, "settlements", 1767312000000, snap, 2, 6)
    metrics = {m["name"]: m["value"] for m in report["tableProfile"]["customMetrics"]}
    assert (metrics["iceberg_snapshot_high32"] << 32) + metrics["iceberg_snapshot_low32"] == snap
    assert metrics["business_date_lag_days_at_commit_utc"] == 1
    fields = {item["name"]: item for item in report["columnProfile"]}
    assert set(fields) == set(profiling.FIELDS)
    assert fields["gross_amount"]["median"] == 6
    assert fields["fee"]["nullProportion"] == 0.5
    assert fields["currency"]["distinctCount"] == 1
    for value in ["PEN", "never-send", "secret", "beneficiary_account"]:
        assert value not in str(report)


def test_empty_profile_and_wrong_count(connection):
    report = profiling.aggregate(connection, "settlements", 1000, 123, 0, 6)
    assert all("min" not in col and "nullProportion" not in col for col in report["columnProfile"])
    with pytest.raises(ValueError, match="Conteo"):
        profiling.aggregate(connection, "settlements", 1000, 123, 1, 6)


def test_profile_persists_once_and_protects_previous_metrics(connection):
    report = profiling.aggregate(connection, "settlements", 1000, 123, 0, 6)
    stored = {}
    client = Mock()

    def write(method, path, payload):
        assert method == "PUT" and path == "tables/identity/tableProfile"
        stored["tables/" + profiling.FQN + "/tableProfile"] = deepcopy(payload["tableProfile"])
        for col in payload["columnProfile"]:
            stored["tables/" + profiling.FQN + "." + col["name"] + "/columnProfile"] = deepcopy(col)

    def get(path, startTs, endTs):
        assert startTs == 999 and endTs == 1001
        return {"data": [stored[path]] if path in stored else []}

    client.call.side_effect = write
    client.get.side_effect = get
    assert profiling.publish(client, {"id": "identity"}, report)
    assert not profiling.publish(client, {"id": "identity"}, report)
    stored["tables/" + profiling.FQN + ".currency/columnProfile"]["nullCount"] = 10
    with pytest.raises(ValueError, match="nullCount"):
        profiling.publish(client, {"id": "identity"}, report)
    client.call.assert_called_once()


@pytest.mark.parametrize(
    "tag",
    ["PII.Sensitive", "Sensitivity.Restricted", "EdepProteccion.Restringido", "External.Private"],
)
def test_reclassification_blocks_read(monkeypatch, tag):
    client = Mock()
    cols = [
        dict(
            name=field,
            dataType={"currency": "STRING", "business_date": "DATE"}.get(field, "DECIMAL"),
            tags=[dict(source="Classification", tagFQN="Sensitivity.Internal")],
        )
        for field in profiling.FIELDS
    ]
    cols[-1]["tags"].append(dict(source="Classification", tagFQN=tag))
    client.entity.return_value = {"columns": cols}
    monkeypatch.setattr(profiling, "verify_table", Mock())
    compute = Mock()
    monkeypatch.setattr(profiling, "compute", compute)
    with pytest.raises(ValueError, match="clasificación"):
        profiling.profile(Mock(), client, profiling.TABLE, write=True)
    compute.assert_not_called()


def test_profile_blocks_table_replacement(monkeypatch):
    client = Mock()
    client.entity.side_effect = [dict(id="1", version=v, columns=[]) for v in (1, 2)]
    monkeypatch.setattr(profiling, "validate_columns", Mock())
    monkeypatch.setattr(profiling, "compute", Mock())
    monkeypatch.setattr(profiling, "cuts", lambda db: {profiling.TABLE: 123})
    with pytest.raises(ValueError, match="sustituidos"):
        profiling.profile(Mock(), client, profiling.TABLE, write=True)
    client.call.assert_not_called()


def test_gate_requires_complete_g03(monkeypatch):
    db = Mock()
    ctx = dict(release="id", hash="aa", tables=22)
    monkeypatch.setattr(gate, "resolve", lambda _: ctx)
    monkeypatch.setattr(gate.stream_assets, "committed", lambda _: [])
    db.execute.return_value.fetchone.return_value = (160,)
    rows = [("G01", 39), ("G02", len(gate.EDGES) + 34), ("G03", 160), ("G04", 22)]
    db.execute.return_value.fetchall.return_value = rows
    assert not gate.verified(db, ctx)
    rows.append(("G03", 161))
    assert not gate.verified(db, ctx)
    rows.append(("G03", 163))
    assert not gate.verified(db, ctx)
    rows.append(("G03", 179))
    assert gate.verified(db, ctx)
    db.execute.return_value.fetchone.return_value = (0,)
    assert not gate.verified(db, ctx)


def test_cold_install_resolves_profile_dependencies_before_policy(monkeypatch):
    existing = set()
    seen = []
    admin = Mock()

    def put(resource, **body):
        if resource == "policies":
            assert {"edep_lake", "organization", "vocabulary"} <= existing
            rules = {rule["name"]: rule for rule in body["rules"]}
            assert rules["profile_silver_finance"] == catalog.PROFILE_RULE
            assert rules["profile_silver_finance"]["operations"] == ["EditDataProfile"]
            bronze = rules["publish_bronze_catalog"]
            assert bronze["resources"] == ["container"]
            assert bronze["operations"] == ["Create", "ViewAll", "EditLineage"]
            assert bronze["condition"] == "matchAnyServiceName('edep_rustfs','edep_sftp')"
            protection = rules["protect_catalog_administration"]
            assert protection["effect"] == "deny"
            assert {"user", "policy", "team", "role", "storageService"} <= set(
                protection["resources"]
            )
            seen.append(body["name"])
        if resource == "services/databaseServices":
            existing.add(body["name"])
        return dict(id=body["name"], name=body["name"])

    admin.put.side_effect = put
    admin.entity.return_value = dict(roles=[dict(name="EdepMetadataWriter")])
    monkeypatch.setattr(catalog, "ensure_organization", lambda _: existing.add("organization"))
    monkeypatch.setattr(catalog, "ensure_vocabulary", lambda _: existing.add("vocabulary"))
    monkeypatch.setattr(catalog, "assign_namespaces", Mock())
    monkeypatch.setattr(catalog.insights, "configure", Mock())
    catalog.provision(admin, "fixture")
    assert seen == ["EdepCatalogWrites"]


def test_no_writer_provisioned_after_incomplete_glossary(monkeypatch):
    admin = Mock()
    monkeypatch.setattr(catalog, "ensure_organization", Mock())
    monkeypatch.setattr(catalog, "ensure_vocabulary", Mock(side_effect=ValueError("incomplete")))
    with pytest.raises(ValueError, match="incomplete"):
        catalog.provision(admin, "fixture")
    assert not any(
        call.args[0] in ("policies", "roles", "users") for call in admin.put.call_args_list
    )


@pytest.mark.parametrize("name", ["silver.payments", "silver.authorizations"])
def test_payment_profiles_are_aggregate_only(connection, name):
    connection.execute("""CREATE TABLE events AS SELECT 12.50 amount, 'PEN' currency,
        'APPROVED' status, DATE '2026-01-01' business_date, 'never-send' account""")
    result = profiling.aggregate(connection, "events", 1000, 123, 1, 5, name)
    fields = {item["name"]: item for item in result["columnProfile"]}
    assert set(fields) == set(profiling.PROFILES[name])
    assert fields["amount"]["median"] == 12.5
    assert fields["status"]["distinctCount"] == 1
    assert all(
        private not in str(result) for private in ("never-send", "APPROVED", "PEN", "account")
    )
    client = Mock()
    client.get.return_value = {"data": []}
    assert not profiling.visible(client, result, profiling.BASE + name)
    assert all(
        call.args[0].startswith("tables/" + profiling.BASE + name + "/")
        or call.args[0].startswith("tables/" + profiling.BASE + name + ".")
        for call in client.get.call_args_list
    )
    client.call.assert_not_called()


def test_unapproved_profile_source_fails_before_io():
    with pytest.raises(ValueError, match="habilitada"):
        profiling.source("", 1, "silver.profiles")


def test_control_link_preserves_manual_descriptions_and_rejects_deleted_case():
    from pe.axiz.pipelines.jobs.python.governance.results import trace

    client = Mock()
    case = dict(id="case", fullyQualifiedName="edep.case", description="Manual")
    args = (client, case, "DQ6-01", "pre_commit", "accuracy")
    with pytest.raises(ValueError, match="Trazabilidad"):
        trace(*args, write=True)
    case["description"] = "Resultados de DQ6-01 calculados por P11 en pre_commit"
    with pytest.raises(ValueError, match="Trazabilidad"):
        trace(*args, write=False)
    client.patch.assert_not_called()
    client.entity.side_effect = lambda *_: dict(
        case, description=client.patch.call_args.args[2][1]["value"]
    )
    trace(*args, write=True)
    assert client.patch.call_args.args[2][0]["op"] == "test"
    case["description"] = client.patch.call_args.args[2][1]["value"]
    assert "ops_reporting.quality_traceability" in case["description"]
    trace(*args, write=False)
    case["deleted"] = True
    with pytest.raises(ValueError, match="Trazabilidad"):
        trace(*args, write=False)
