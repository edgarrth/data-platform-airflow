"""Contratos de la línea base, CDC y plantillas de operación."""

import csv
import io
import json
from decimal import Decimal
from pathlib import Path

import pytest
from pe.axiz.simulators.generator.baseline import Baseline

ROOT = Path(__file__).resolve().parents[2] / "infrastructure"


def test_seed_is_reproducible_and_reconciles():
    model = Baseline()
    assert model.identity == Baseline().identity != Baseline(seed=43).identity
    payments = {}
    for auth, payment in model.events():
        if payment:
            assert payment["authorization_id"] == auth["authorization_id"]
            assert payment["amount"] == auth["amount"] and auth["status"] == "APPROVED"
            payments[payment["transaction_id"]] = payment
    assert len(payments) == 10000
    totals = {"PEN": Decimal(0), "USD": Decimal(0)}
    files = dict(model.files())
    assert len(files) == 10 and files == dict(Baseline().files())
    seen = set()
    for body in files.values():
        for entry in csv.DictReader(io.StringIO(body.decode())):
            item = payments[entry["transaction_id"]]
            assert item["status"] == "CAPTURED" and item["transaction_id"] not in seen
            assert item["amount"] == entry["gross_amount"]
            totals[entry["currency"]] += Decimal(entry["net_amount"])
            seen.add(item["transaction_id"])
    assert model.oracle() == dict(captures=len(seen), net={k: str(v) for k, v in totals.items()})
    assert seen == {key for key, item in payments.items() if item["status"] == "CAPTURED"}


@pytest.mark.parametrize("name", ["postgresql", "mongodb"])
def test_debezium_uses_provider_and_native_envelopes(name):
    spec = json.loads((ROOT / f"config/cdc/{name}.json").read_text())
    assert spec["tombstones.on.delete"] == "true" and spec["snapshot.mode"] == "initial"
    assert "transforms" not in spec
    assert any(value.startswith("${file:/run/secrets/") for value in spec.values())
    if name == "mongodb":
        assert spec["capture.mode.full.update.type"] == "post_image"
        assert spec["capture.mode"] == "change_streams_update_full_with_pre_image"


def test_templates_only_use_the_two_datasources():
    files = list((ROOT / "config/grafana/dashboards").glob("*.json"))
    assert len(files) == 9
    for path in files:
        dashboard = json.loads(path.read_text())
        assert dashboard["uid"] == path.stem and dashboard["editable"]
        assert dashboard["time"] == {"from": "now-24h", "to": "now"}
        for panel in dashboard["panels"]:
            assert panel["datasource"]["uid"] in {"edep-prometheus", "edep-postgres-ops"}
            for target in panel["targets"]:
                if "rawSql" in target:
                    sql = target["rawSql"]
                    assert "ops_reporting." in sql
                    # Un incidente vigente o una generación activa persiste fuera de las últimas 24 h.
                    if panel["title"] == "Generación de trabajos Flink":
                        assert "FROM ops_reporting.flink_runtime" in sql and "$__time" not in sql
                    elif panel["title"] == "Último estado por modelo activo":
                        assert (
                            "FROM ops_reporting.model_alert_state" in sql and "$__time" not in sql
                        )
                    else:
                        assert "$__time" in sql
