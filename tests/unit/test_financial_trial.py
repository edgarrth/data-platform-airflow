import json
from decimal import Decimal
from uuid import uuid4

import pytest

from scripts.financial_checks import DIRECT, GRAINS, compare, ratio
from scripts.financial_trial import STAGES, probe, validate_report


def test_decimal_control():
    assert ratio(5, 4) == Decimal("1.25")
    assert ratio(0, 0) is None
    compare([("USD", "0.333333333333333")], {"USD": ratio(1, 3)})
    for rows in (
        [],
        [("USD", 1), ("USD", 1)],
        [("USD", None)],
        [("USD", "NaN")],
        [("PEN", 1)],
        [("USD", "1.01")],
    ):
        with pytest.raises(ValueError):
            compare(rows, {"USD": 1})


def test_isolated_only(monkeypatch):
    monkeypatch.setenv("COMPOSE_PROJECT_NAME", "development")
    for name in ("development", "edep-test-" + "a" * 16):
        with pytest.raises(ValueError):
            probe("compose", name, "")


def test_no_pass_on_missing_airflow_evidence(tmp_path):
    steps = [name for stage in STAGES for name in stage]
    report = dict(mode="host", project="lab", status="FAILED", stage=steps[0])
    assert validate_report(report, "host", "lab", []) == "BLOCKED"
    report["stage"] = "financial_checks"
    assert validate_report(report, "host", "lab", []) == "FAILED"
    report.update(status="PASS", completed=steps)
    with pytest.raises(ValueError, match="Airflow"):
        validate_report(report, "host", "lab", [])
    with pytest.raises(ValueError, match="laboratorio"):
        validate_report(report, "compose", "lab", [])
    proof = tmp_path / "demo.json"
    proof.write_text(
        json.dumps(
            dict(
                status="PASS",
                dags={name: dict(state="success", dag_run_id="demo") for name in steps},
            )
        )
    )
    values = {"USD": "2.5", "PEN": "3.75"}
    rows = [
        dict(
            metric=k, start=start, end="2026-02-01", expected=values, direct=values, observed=values
        )
        for k in DIRECT
        for start in ("2026-01-01", "2026-01-15")
    ]
    negatives = [
        "STALE_RELEASE",
        "AMBIGUOUS_CURRENCY",
        "AMBIGUOUS_TERM",
        "UNSUPPORTED_DIMENSION",
        "INVALID_PARAMETER",
        "QUERY_BUDGET_EXCEEDED",
    ]
    report["checks"] = dict(
        semantic=str(uuid4()),
        gold=str(uuid4()),
        governance=dict(G01=22, G02=24, G03=9, G04=22),
        views={
            k: dict(grain=grain, rows=1, table="t", contract="c", source="s", columns=["x"])
            for k, grain in GRAINS.items()
        },
        queries=dict(positive=rows, negative=negatives, zero_denominator="NULL"),
    )
    assert validate_report(report, "host", "lab", [proof]) == "PASS"
    rows[0]["direct"] = {**values, "USD": "2.55"}
    with pytest.raises(ValueError, match="valor"):
        validate_report(report, "host", "lab", [proof])
    rows[0]["direct"] = values
    rows.pop()
    with pytest.raises(ValueError, match="indicadores"):
        validate_report(report, "host", "lab", [proof])
